//! Whole-disk FSEvents stream, directory granularity, replayable by event id.

use std::ffi::{CStr, c_void};
use std::sync::mpsc::Sender;

pub const MUST_SCAN_SUBDIRS: u32 = 0x1;
pub const USER_DROPPED: u32 = 0x2;
pub const KERNEL_DROPPED: u32 = 0x4;
pub const HISTORY_DONE: u32 = 0x10;
const CREATE_FLAG_NO_DEFER: u32 = 0x2;

/// How long fseventsd may hold an event while batching it with more: under
/// churn 0.5 s turns a wakeup per write into one per burst. NO_DEFER still
/// pushes an isolated change through at once.
const LATENCY: f64 = 0.5;

pub struct Event {
    pub path: Vec<u8>,
    pub flags: u32,
    pub id: u64,
    /// Which `watch` delivered it (its `stream` number).
    pub stream: u32,
}

/// A stream's callback context.
struct Info {
    tx: Sender<Vec<Event>>,
    stream: u32,
    /// The data dir: events under it always pass the skip filter (a
    /// follower sees its owner's writes).
    ours: Vec<u8>,
}

#[repr(C)]
struct Context {
    version: isize,
    info: *mut c_void,
    retain: *const c_void,
    release: *const c_void,
    copy_description: *const c_void,
}

type Callback = extern "C" fn(*mut c_void, *mut c_void, usize, *mut c_void, *const u32, *const u64);

/// CoreServices (and the CoreFoundation it brings) are loaded on first use,
/// not linked: CoreFoundation's initializer costs every process that links
/// it ~1 ms at launch, and only the daemon watches the disk.
struct Api {
    create: unsafe extern "C" fn(*const c_void, Callback, *const Context, *const c_void, u64, f64, u32) -> *mut c_void,
    set_queue: unsafe extern "C" fn(*mut c_void, *mut c_void),
    start: unsafe extern "C" fn(*mut c_void) -> u8,
    stop: unsafe extern "C" fn(*mut c_void),
    invalidate: unsafe extern "C" fn(*mut c_void),
    release: unsafe extern "C" fn(*mut c_void),
    current_id: unsafe extern "C" fn() -> u64,
    cf_release: unsafe extern "C" fn(*const c_void),
    string: unsafe extern "C" fn(*const c_void, *const i8, u32) -> *const c_void,
    array: unsafe extern "C" fn(*const c_void, *const *const c_void, isize, *const c_void) -> *const c_void,
    array_callbacks: *const c_void,
}

// Function pointers and a constant's address: fine to share.
unsafe impl Send for Api {}
unsafe impl Sync for Api {}

fn api() -> &'static Api {
    static API: std::sync::OnceLock<Api> = std::sync::OnceLock::new();
    API.get_or_init(|| unsafe {
        let open = |path: &CStr| {
            let h = libc::dlopen(path.as_ptr(), libc::RTLD_LAZY);
            assert!(!h.is_null(), "cannot load {path:?}");
            h
        };
        let (cs, cf) = (
            open(c"/System/Library/Frameworks/CoreServices.framework/CoreServices"),
            open(c"/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation"),
        );
        Api {
            create: sym(cs, c"FSEventStreamCreate"),
            set_queue: sym(cs, c"FSEventStreamSetDispatchQueue"),
            start: sym(cs, c"FSEventStreamStart"),
            stop: sym(cs, c"FSEventStreamStop"),
            invalidate: sym(cs, c"FSEventStreamInvalidate"),
            release: sym(cs, c"FSEventStreamRelease"),
            current_id: sym(cs, c"FSEventsGetCurrentEventId"),
            cf_release: sym(cf, c"CFRelease"),
            string: sym(cf, c"CFStringCreateWithCString"),
            array: sym(cf, c"CFArrayCreate"),
            array_callbacks: sym(cf, c"kCFTypeArrayCallBacks"),
        }
    })
}

/// A symbol of a loaded image, as `T` (a function pointer, or a data
/// symbol's address).
unsafe fn sym<T>(h: *mut c_void, name: &CStr) -> T {
    let p = unsafe { libc::dlsym(h, name.as_ptr()) };
    assert!(!p.is_null(), "missing {name:?}");
    unsafe { std::mem::transmute_copy(&p) }
}

/// The newest event id on the system.
pub fn current_id() -> u64 {
    unsafe { (api().current_id)() }
}

unsafe extern "C" {
    fn dispatch_queue_create(label: *const i8, attr: *const c_void) -> *mut c_void;
    fn dispatch_queue_attr_make_with_qos_class(attr: *const c_void, qos: u32, relative_priority: i32) -> *const c_void;
    fn dispatch_release(obj: *mut c_void);
}

extern "C" fn on_events(_s: *mut c_void, info: *mut c_void, n: usize, paths: *mut c_void, flags: *const u32, ids: *const u64) {
    let info = unsafe { &*(info as *const Info) };
    let paths = paths as *const *const i8;
    // Events under a skipped folder are dropped here rather than waking the
    // apply loop — but never events on "/" (drop and history flags live on
    // it), HISTORY_DONE, or ones under the data dir.
    let keep =
        |path: &[u8], flags: u32| path == b"/" || flags & HISTORY_DONE != 0 || crate::engine::under(path, &info.ours) || !crate::walk::blocked(path);
    let batch: Vec<Event> = (0..n)
        .map(|i| unsafe {
            Event { path: CStr::from_ptr(*paths.add(i)).to_bytes().to_vec(), flags: *flags.add(i), id: *ids.add(i), stream: info.stream }
        })
        .filter(|e| keep(&e.path, e.flags))
        .collect();
    if !batch.is_empty() {
        let _ = info.tx.send(batch);
    }
}

extern "C" fn release_info(info: *const c_void) {
    if !info.is_null() {
        drop(unsafe { Box::from_raw(info as *mut Info) });
    }
}

/// A running stream and its queue; dropping it stops it and frees both.
pub struct Stream {
    a: &'static Api,
    s: *mut c_void,
    q: *mut c_void,
}

// The stream is only started and stopped, never shared mid-call.
unsafe impl Send for Stream {}
unsafe impl Sync for Stream {}

impl Drop for Stream {
    fn drop(&mut self) {
        unsafe {
            (self.a.stop)(self.s);
            (self.a.invalidate)(self.s);
            (self.a.release)(self.s);
            dispatch_release(self.q);
        }
    }
}

/// Watch `/` from `since` (an event id). Batches of directory-level events,
/// stamped with `stream`, arrive on `tx` until the returned stream is
/// dropped. `ours` (the data dir) always passes the skip filter.
/// None: FSEvents would not start it.
pub fn watch(since: u64, tx: Sender<Vec<Event>>, stream: u32, ours: &[u8]) -> Option<Stream> {
    watch_by(api(), since, tx, stream, ours)
}

fn watch_by(a: &'static Api, since: u64, tx: Sender<Vec<Event>>, stream: u32, ours: &[u8]) -> Option<Stream> {
    unsafe {
        let root = (a.string)(std::ptr::null(), c"/".as_ptr(), 0x0800_0100);
        let arr = (a.array)(std::ptr::null(), &root, 1, a.array_callbacks);
        let ctx = Context {
            version: 0,
            info: Box::into_raw(Box::new(Info { tx, stream, ours: ours.to_vec() })) as *mut c_void,
            retain: std::ptr::null(),
            release: release_info as *const c_void,
            copy_description: std::ptr::null(),
        };
        // Not IgnoreSelf: linked into an app, the app's own renames and moves
        // are exactly what its search must see.
        let s = (a.create)(std::ptr::null(), on_events, &ctx, arr, since, LATENCY, CREATE_FLAG_NO_DEFER);
        (a.cf_release)(arr);
        (a.cf_release)(root);
        if s.is_null() {
            // `Info` is left allocated: whether FSEvents released it on its
            // way out isn't documented, and freeing it twice is worse.
            return None;
        }
        // The callback only copies paths out, but it must not queue behind
        // busy threads (a first build runs on every core at user-initiated
        // QoS): fseventsd drops what a client falls behind on, and the drop
        // costs a relist of every folder changed since the last sync.
        let qos = libc::qos_class_t::QOS_CLASS_USER_INITIATED as u32;
        let q = dispatch_queue_create(c"fsearch.fsevents".as_ptr(), dispatch_queue_attr_make_with_qos_class(std::ptr::null(), qos, 0));
        (a.set_queue)(s, q);
        if (a.start)(s) == 0 {
            // (Only a started stream may be stopped.)
            (a.invalidate)(s);
            (a.release)(s);
            dispatch_release(q);
            return None;
        }
        Some(Stream { a, s, q })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::time::Duration;

    unsafe extern "C" {
        fn dispatch_set_context(obj: *mut c_void, context: *mut c_void);
        fn dispatch_set_finalizer_f(obj: *mut c_void, finalizer: extern "C" fn(*mut c_void));
    }

    /// The calls a fake stream got, in order.
    static CALLS: Mutex<Vec<&str>> = Mutex::new(Vec::new());

    fn call(name: &'static str) {
        CALLS.lock().unwrap().push(name);
    }

    unsafe extern "C" fn create(_: *const c_void, _: Callback, ctx: *const Context, _: *const c_void, _: u64, _: f64, _: u32) -> *mut c_void {
        unsafe { (*ctx).info }
    }
    unsafe extern "C" fn create_fails(_: *const c_void, _: Callback, _: *const Context, _: *const c_void, _: u64, _: f64, _: u32) -> *mut c_void {
        std::ptr::null_mut()
    }
    unsafe extern "C" fn set_queue(_: *mut c_void, q: *mut c_void) {
        extern "C" fn freed(_: *mut c_void) {
            call("queue freed");
        }
        unsafe {
            // (A finalizer runs only for an object with a context.)
            dispatch_set_context(q, std::ptr::dangling_mut());
            dispatch_set_finalizer_f(q, freed);
        }
    }
    unsafe extern "C" fn start(_: *mut c_void) -> u8 {
        call("start");
        1
    }
    unsafe extern "C" fn start_fails(_: *mut c_void) -> u8 {
        0
    }
    unsafe extern "C" fn stop(_: *mut c_void) {
        call("stop");
    }
    unsafe extern "C" fn invalidate(_: *mut c_void) {
        call("invalidate");
    }
    unsafe extern "C" fn release(s: *mut c_void) {
        call("release");
        release_info(s);
    }

    /// A stream that FSEvents won't create or start is None, not one that
    /// never delivers; whatever was made for a stream is freed with it.
    #[test]
    fn failed_streams_are_none_and_queues_are_freed() {
        let fake = |create, start| &*Box::leak(Box::new(Api { create, set_queue, start, stop, invalidate, release, ..*api() }));
        let run = |a: &'static Api, last: &str| {
            let made = watch_by(a, 0, std::sync::mpsc::channel().0, 1, b"/d").is_some();
            // (libdispatch frees a queue in its own time.)
            (0..100).take_while(|_| !CALLS.lock().unwrap().contains(&last)).for_each(|_| std::thread::sleep(Duration::from_millis(10)));
            (made, std::mem::take(&mut *CALLS.lock().unwrap()))
        };
        let ok = run(fake(create, start), "queue freed");
        let unstarted = run(fake(create, start_fails), "queue freed");
        let uncreated = run(fake(create_fails, start), "");
        assert_eq!(ok, (true, vec!["start", "stop", "invalidate", "release", "queue freed"]));
        assert_eq!(unstarted, (false, vec!["invalidate", "release", "queue freed"]));
        assert_eq!(uncreated, (false, vec![]));
    }
}
