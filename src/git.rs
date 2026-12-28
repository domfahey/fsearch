//! Git status for search results (annotations, `git:modified` filters) and
//! which files your recent commits touched (frecency). A repo's status is read
//! once with `git status`, then only for the folders FSEvents reports
//! changed, in the background: a search never waits on git, and a busy repo
//! costs a pathspec-limited status per change instead of a full one (on
//! Chromium 0.05-0.13 s vs 7.5 s).

use crate::frecency::decay;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

/// Status bits. Changed in the worktree:
pub const MODIFIED: u8 = 1;
/// Changed in the index (staged): also ADDED, RENAMED or DELETED.
pub const STAGED: u8 = 2;
pub const ADDED: u8 = 4;
pub const RENAMED: u8 = 8;
pub const DELETED: u8 = 16;
pub const UNTRACKED: u8 = 32;
pub const IGNORED: u8 = 64;
pub const CONFLICT: u8 = 128;

/// The word results carry for a status (none when clean).
pub fn word(s: u8) -> Option<&'static str> {
    Some(match s {
        0 => return None,
        s if s & CONFLICT != 0 => "conflict",
        s if s & UNTRACKED != 0 => "untracked",
        s if s & IGNORED != 0 => "ignored",
        s if s & MODIFIED != 0 => "modified",
        s if s & ADDED != 0 => "added",
        s if s & RENAMED != 0 => "renamed",
        s if s & DELETED != 0 => "deleted",
        _ => "staged",
    })
}

/// A `git:` filter (`git:modified`, or a prefix: `git:m`).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Sel {
    /// Changed in any way: modified, staged, untracked (fff's sense).
    Modified,
    Untracked,
    Staged,
    Clean,
    Ignored,
    Tracked,
    Conflict,
}

impl Sel {
    pub fn parse(v: &str) -> Option<Sel> {
        let all = [
            ("modified", Sel::Modified),
            ("untracked", Sel::Untracked),
            ("staged", Sel::Staged),
            ("clean", Sel::Clean),
            ("ignored", Sel::Ignored),
            ("tracked", Sel::Tracked),
            ("conflict", Sel::Conflict),
        ];
        all.into_iter().find(|(n, _)| !v.is_empty() && n.starts_with(v)).map(|(_, s)| s)
    }

    /// Does a file with status `s` (None: in no repo) pass?
    pub fn test(self, s: Option<u8>) -> bool {
        let Some(s) = s else { return false };
        match self {
            Sel::Modified => s & !IGNORED != 0,
            Sel::Untracked => s & UNTRACKED != 0,
            Sel::Staged => s & STAGED != 0,
            Sel::Clean => s == 0,
            Sel::Ignored => s & IGNORED != 0,
            Sel::Tracked => s & (UNTRACKED | IGNORED) == 0,
            Sel::Conflict => s & CONFLICT != 0,
        }
    }

    /// The statuses a snapshot lists: such files can be enumerated. (Clean
    /// and tracked files aren't listed, so those filters check each hit.)
    pub fn listed(self) -> bool {
        !matches!(self, Sel::Clean | Sel::Tracked)
    }
}

/// What a repo's status said: paths relative to its root, files and the
/// folders git reports whole (untracked or ignored, `dir/`).
#[derive(Default, Clone)]
pub struct Snap {
    pub files: HashMap<Box<[u8]>, u8>,
    pub dirs: HashMap<Box<[u8]>, u8>,
    /// Your own commits of the last two months (non-merge, under 50 files
    /// each) as frecency at `at`: each an open of its files when written.
    pub history: HashMap<Box<[u8]>, f32>,
    pub at: u32,
    /// The commit HEAD was at when `history` was read.
    head: Vec<u8>,
    /// Its config names programs git would run (see `Git::trusted`): no
    /// status is read.
    untrusted: bool,
}

impl Snap {
    pub fn status(&self, rel: &[u8]) -> u8 {
        if rel == b".git" || rel.starts_with(b".git/") {
            return IGNORED;
        }
        if let Some(&s) = self.files.get(rel) {
            return s;
        }
        let mut p = rel;
        loop {
            if let Some(&s) = self.dirs.get(p) {
                return s;
            }
            match p.iter().rposition(|&b| b == b'/') {
                Some(i) => p = &p[..i],
                None => return 0,
            }
        }
    }
}

pub struct Repo {
    pub root: Vec<u8>,
    snap: RwLock<Option<Arc<Snap>>>,
    loaded: (Mutex<bool>, Condvar),
    /// Changes waiting to be read: folders (relative; true: and all below)
    /// and whether `.git` changed (index, HEAD, refs).
    pending: Mutex<(HashMap<Vec<u8>, bool>, bool)>,
    last_event: AtomicU64,
    /// When a search last asked (ms): repos unused for a while are dropped.
    used: AtomicU64,
    queued: AtomicBool,
}

impl Repo {
    /// The latest snapshot, waiting up to `wait` for the first.
    pub fn snap(&self, wait: Duration) -> Option<Arc<Snap>> {
        self.used.store(ms(), Ordering::Relaxed);
        if wait > Duration::ZERO {
            let (m, cv) = &self.loaded;
            drop(cv.wait_timeout_while(m.lock().unwrap(), wait, |done| !*done).unwrap());
        }
        self.snap.read().unwrap().clone()
    }

    fn rel<'a>(&self, path: &'a [u8]) -> Option<&'a [u8]> {
        let r = path.strip_prefix(self.root.as_slice())?;
        match r {
            [] => Some(r),
            [b'/', rest @ ..] => Some(rest),
            _ => None,
        }
    }
}

pub struct Git {
    home: Vec<u8>,
    bin: Option<std::path::PathBuf>,
    repos: Mutex<Vec<Arc<Repo>>>,
    /// Folder → the repo holding it (None: none), as found walking up.
    dirs: Mutex<HashMap<Vec<u8>, Option<Arc<Repo>>>>,
    work: Mutex<Sender<Arc<Repo>>>,
}

/// Changes settle this long before a repo is re-read.
const QUIET: Duration = Duration::from_millis(100);
/// A repo no search asked about for this long is dropped (re-read when
/// asked again), so only repos in use cost anything...
const IDLE_MS: u64 = 20 * 60 * 1000;
/// ...checked this often while any is held (never, with none: no wakeups).
const IDLE_CHECK: Duration = Duration::from_secs(5 * 60);
/// A git command still running after this long is killed.
const GIT_TIMEOUT: Duration = Duration::from_secs(60);

/// The git command running now (one at a time: the worker's), as its own
/// process group, until its output is in.
static RUNNING: AtomicI32 = AtomicI32::new(0);

/// Have SIGTERM and SIGINT stop the running git command too, then the
/// daemon as before: it would run on, orphaned (a Chromium status, seconds).
pub fn kill_on_term() {
    extern "C" fn on_term(sig: i32) {
        let p = RUNNING.load(Ordering::Relaxed);
        if p > 0 {
            unsafe { libc::kill(-p, libc::SIGKILL) };
        }
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
            libc::raise(sig);
        }
    }
    for sig in [libc::SIGTERM, libc::SIGINT] {
        unsafe { libc::signal(sig, on_term as extern "C" fn(i32) as libc::sighandler_t) };
    }
}
/// Past this many changed folders at once, re-read the whole repo.
const MAX_PATHSPECS: usize = 2000;

fn ms() -> u64 {
    static T0: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    T0.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

impl Git {
    pub fn new(home: &str) -> Arc<Git> {
        let (tx, rx) = std::sync::mpsc::channel();
        let g =
            Arc::new(Git { home: home.as_bytes().to_vec(), bin: git_bin(), repos: Mutex::default(), dirs: Mutex::default(), work: Mutex::new(tx) });
        let w = Arc::downgrade(&g);
        std::thread::Builder::new().name("fsearch-git".into()).spawn(move || Self::worker(w, rx)).expect("spawn");
        g
    }

    /// The repo holding `path` (a file or folder), found walking up from
    /// its folder (remembered per folder); not one rooted at the home
    /// folder or `/` (dotfiles: not a project).
    pub fn repo(&self, path: &[u8]) -> Option<Arc<Repo>> {
        self.bin.as_ref()?;
        let dir = &path[..path.iter().rposition(|&b| b == b'/').unwrap_or(0)];
        let mut memo = self.dirs.lock().unwrap();
        let mut seen = Vec::new();
        let mut d = dir;
        let found = loop {
            if let Some(r) = memo.get(d) {
                break r.clone();
            }
            seen.push(d.to_vec());
            if d.len() > 1 && d != self.home.as_slice() && std::fs::symlink_metadata(OsStr::from_bytes(&[d, b"/.git"].concat())).is_ok() {
                break Some(self.add(d));
            }
            match d.iter().rposition(|&b| b == b'/') {
                Some(i) if d.len() > 1 => d = &d[..i.max(1)],
                _ => break None,
            }
        };
        if memo.len() > 100_000 {
            memo.clear();
        }
        for s in seen {
            memo.insert(s, found.clone());
        }
        found
    }

    /// `repo`, its status read (in the background) if it isn't yet: only
    /// the repos searches are about get read, never every repo a result
    /// happens to be in (a full status costs seconds on a big one).
    pub fn load(&self, path: &[u8]) -> Option<Arc<Repo>> {
        let r = self.repo(path)?;
        r.used.store(ms(), Ordering::Relaxed);
        if r.snap.read().unwrap().is_none() {
            self.kick(&r);
        }
        Some(r)
    }

    fn add(&self, root: &[u8]) -> Arc<Repo> {
        let mut repos = self.repos.lock().unwrap();
        if let Some(r) = repos.iter().find(|r| r.root == root) {
            return r.clone();
        }
        let r = Arc::new(Repo {
            root: root.to_vec(),
            snap: RwLock::new(None),
            loaded: (Mutex::new(false), Condvar::new()),
            pending: Mutex::default(),
            last_event: AtomicU64::new(0),
            used: AtomicU64::new(ms()),
            queued: AtomicBool::new(false),
        });
        repos.push(r.clone());
        r
    }

    /// The status of `path`: None if it is in no repo, or one whose status
    /// isn't read (see `load`).
    pub fn status(&self, path: &[u8]) -> Option<u8> {
        let r = self.repo(path)?;
        let s = r.snap(Duration::ZERO)?;
        // An unread repo is not a clean tree.
        if s.untrusted {
            return None;
        }
        Some(s.status(r.rel(path)?))
    }

    /// `path`'s frecency from your commits (`Snap::history`), now; 0 if its
    /// repo's status isn't read.
    pub fn history(&self, path: &[u8], now: u32) -> f32 {
        let Some(r) = self.repo(path) else { return 0.0 };
        let Some(s) = r.snap(Duration::ZERO) else { return 0.0 };
        r.rel(path).and_then(|rel| s.history.get(rel)).map_or(0.0, |&h| h * decay(now.saturating_sub(s.at)))
    }

    /// The files your commits touched under `dir`, by the history of the
    /// repo holding it, with their frecency now.
    pub fn history_under(&self, dir: &[u8], now: u32) -> Vec<(Vec<u8>, f32)> {
        let Some(r) = self.repo(&[dir, b"/."].concat()) else { return Vec::new() };
        let Some(s) = r.snap(Duration::ZERO) else { return Vec::new() };
        let d = decay(now.saturating_sub(s.at));
        let paths = s.history.iter().map(|(rel, &h)| ([&r.root[..], b"/", rel].concat(), h * d));
        paths.filter(|(p, _)| p.starts_with(dir) && p.get(dir.len()) == Some(&b'/')).collect()
    }

    /// Repos already known at or under `dir`.
    pub fn known_under(&self, dir: &[u8]) -> Vec<Arc<Repo>> {
        let under = |r: &&Arc<Repo>| r.root.starts_with(dir) && (dir.ends_with(b"/") || r.root.get(dir.len()).is_none_or(|&b| b == b'/'));
        self.repos.lock().unwrap().iter().filter(under).cloned().collect()
    }

    /// FSEvents saw these folders change (`Engine::on_change`; true: and
    /// maybe anything below, as when it lost track of a subtree or of /):
    /// queue the ones in loaded repos.
    pub fn changed(&self, dirs: &[(&[u8], bool)]) {
        // A memoized folder that gained or lost a `.git` (git init, rm -rf)
        // makes the memo stale.
        {
            let mut memo = self.dirs.lock().unwrap();
            let mut stale = HashSet::new();
            for &(d, below) in dirs {
                // A recursive event can hide a .git change anywhere below d.
                let changed = |r: &Option<Arc<Repo>>| {
                    let root = r.as_ref().is_some_and(|r| r.root == d);
                    root != std::fs::symlink_metadata(OsStr::from_bytes(&[d, b"/.git"].concat())).is_ok()
                };
                if below || memo.get(d).is_some_and(changed) {
                    stale.insert(std::path::Path::new(OsStr::from_bytes(d)));
                }
            }
            if stale.contains(std::path::Path::new("/")) {
                memo.clear();
            } else if !stale.is_empty() {
                memo.retain(|p, _| !std::path::Path::new(OsStr::from_bytes(p)).ancestors().any(|a| stale.contains(a)));
            }
        }
        let repos = self.repos.lock().unwrap().clone();
        let mut hit: Vec<&Arc<Repo>> = Vec::new();
        for &(d, below) in dirs {
            // Anything below a folder above a repo: all of the repo.
            let above = |r: &&Arc<Repo>| below && r.root.starts_with(d) && (d.ends_with(b"/") || r.root.get(d.len()) == Some(&b'/'));
            let mut todo: Vec<(&Arc<Repo>, &[u8])> = repos.iter().filter(above).map(|r| (r, &b""[..])).collect();
            // The deepest repo holding it decides (a nested repo is its own).
            todo.extend(repos.iter().filter_map(|r| Some((r, r.rel(d)?))).max_by_key(|(r, _)| r.root.len()));
            for (r, rel) in todo {
                let mut p = r.pending.lock().unwrap();
                if rel == b".git" || rel.starts_with(b".git/refs") || rel == b".git/info" {
                    p.1 = true;
                } else if !rel.starts_with(b".git/") {
                    *p.0.entry(rel.to_vec()).or_insert(false) |= below;
                } else {
                    continue;
                }
                if !hit.iter().any(|h| Arc::ptr_eq(h, r)) {
                    hit.push(r);
                }
            }
        }
        for r in hit {
            r.last_event.store(ms(), Ordering::Relaxed);
            self.kick(r);
        }
    }

    fn kick(&self, r: &Arc<Repo>) {
        if !r.queued.swap(true, Ordering::Relaxed) {
            let _ = self.work.lock().unwrap().send(r.clone());
        }
    }

    fn worker(owner: std::sync::Weak<Git>, rx: Receiver<Arc<Repo>>) {
        let mut queue: Vec<Arc<Repo>> = Vec::new();
        loop {
            let Some(g) = owner.upgrade() else { return };
            let wait = match queue.is_empty() {
                true if g.repos.lock().unwrap().is_empty() => None,
                true => Some(IDLE_CHECK),
                false => Some(QUIET),
            };
            // Git owns the sender. Holding it while waiting keeps the channel alive forever.
            drop(g);
            let got = match wait {
                None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                Some(t) => rx.recv_timeout(t),
            };
            match got {
                Ok(r) => queue.push(r),
                Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {}
            }
            let Some(g) = owner.upgrade() else { return };
            queue.extend(rx.try_iter());
            queue.dedup_by(|a, b| Arc::ptr_eq(a, b));
            let now = ms();
            let ripe = |r: &Arc<Repo>| {
                r.snap.read().unwrap().is_none() || now.saturating_sub(r.last_event.load(Ordering::Relaxed)) >= QUIET.as_millis() as u64
            };
            while let Some(i) = queue.iter().position(ripe) {
                let r = queue.swap_remove(i);
                r.queued.store(false, Ordering::Relaxed);
                g.refresh(&r);
            }
            g.drop_idle();
        }
    }

    /// Forget repos no search asked about lately (their status goes stale
    /// unwatched; they're re-read when asked again).
    fn drop_idle(&self) {
        let now = ms();
        let mut repos = self.repos.lock().unwrap();
        let idle: Vec<Arc<Repo>> = repos.iter().filter(|r| now.saturating_sub(r.used.load(Ordering::Relaxed)) > IDLE_MS).cloned().collect();
        if idle.is_empty() {
            return;
        }
        repos.retain(|r| !idle.iter().any(|i| Arc::ptr_eq(i, r)));
        drop(repos);
        self.dirs.lock().unwrap().retain(|_, r| r.as_ref().is_none_or(|r| !idle.iter().any(|i| Arc::ptr_eq(i, r))));
    }

    /// Bring a repo's snapshot up to date: all of it the first time, then
    /// the folders that changed, and the index when `.git` did.
    fn refresh(&self, r: &Repo) {
        let (dirs, head) = std::mem::take(&mut *r.pending.lock().unwrap());
        let old = r.snap.read().unwrap().clone();
        let t = Instant::now();
        let new = match old {
            None => self.read_all(r),
            Some(old) => self.update(r, &old, dirs, head),
        };
        if let Some(s) = new {
            *r.snap.write().unwrap() = Some(Arc::new(s));
        }
        let first = !std::mem::replace(&mut *r.loaded.0.lock().unwrap(), true);
        r.loaded.1.notify_all();
        if first || t.elapsed() > Duration::from_millis(500) {
            eprintln!("{} git: read {} in {:.2?}", fsearch::query::now_secs(), String::from_utf8_lossy(&r.root), t.elapsed());
        }
    }

    fn read_all(&self, r: &Repo) -> Option<Snap> {
        let mut s = Snap::default();
        if !self.trusted(&r.root) {
            s.untrusted = true;
            return Some(s);
        }
        for (path, bits) in parse(&self.run(&r.root, &status_args(), &[])?) {
            insert(&mut s, path, bits);
        }
        s.head = self.head(&r.root);
        (s.history, s.at) = self.history_of(&r.root);
        Some(s)
    }

    /// Whether git can be run in the repo: not if its own config (the
    /// repo's, the worktree's, or a file either includes) names a filter
    /// (`git status` runs clean filters on changed files), which would then
    /// run with the daemon's Full Disk Access; nor if that can't be told.
    /// Such a repo gets no status.
    fn trusted(&self, root: &[u8]) -> bool {
        let args = ["config", "--show-scope", "--includes", "-z", "--get-regexp", r"^filter\..*\.(clean|smudge|process)$"];
        // Each a scope, then the key and value, both ending in a NUL: None
        // if there is none, or the last is cut short.
        let scopes = |out: &[u8]| {
            let f: Vec<Vec<u8>> = out.strip_suffix(b"\0")?.split(|&b| b == 0).map(<[u8]>::to_vec).collect();
            f.len().is_multiple_of(2).then(|| f.into_iter().step_by(2).collect::<Vec<_>>())
        };
        let why = match self.run_code(root, &args, &[]).map(|(out, code)| (scopes(&out), code)) {
            // Yours are fine.
            Some((Some(s), Some(0))) if s.iter().all(|s| matches!(&s[..], b"system" | b"global" | b"command")) => return true,
            Some((Some(_), Some(0))) => "configures its own filters",
            // No such key.
            Some((_, Some(1))) => return true,
            _ => "has a config git can't check",
        };
        eprintln!("{} git: {} {why}; not reading its status", fsearch::query::now_secs(), String::from_utf8_lossy(root));
        false
    }

    /// The commit HEAD is at (empty before the first).
    fn head(&self, root: &[u8]) -> Vec<u8> {
        self.run(root, &["rev-parse", "-q", "--verify", "HEAD"], &[]).unwrap_or_default()
    }

    fn update(&self, r: &Repo, old: &Snap, dirs: HashMap<Vec<u8>, bool>, head: bool) -> Option<Snap> {
        if old.untrusted {
            // Until its config changes (`.git` did).
            return if head { self.read_all(r) } else { None };
        }
        // Every time: a file its config includes changes with no event here.
        if !self.trusted(&r.root) {
            return Some(Snap { untrusted: true, ..Snap::default() });
        }
        let mut s = old.clone();
        // A changed .gitignore re-decides everything below it.
        let mut dirs = dirs;
        for (d, rec) in dirs.iter_mut() {
            let gi = [&r.root[..], b"/", d, if d.is_empty() { b"" } else { b"/" }, b".gitignore"].concat();
            let fresh = std::fs::metadata(OsStr::from_bytes(&gi))
                .and_then(|m| m.modified())
                .is_ok_and(|m| m.elapsed().is_ok_and(|e| e < Duration::from_secs(5)));
            *rec |= fresh;
        }
        if dirs.iter().any(|(d, rec)| *rec && d.is_empty()) || dirs.len() > MAX_PATHSPECS {
            return self.read_all(r);
        }
        let mut specs: Vec<Vec<u8>> = Vec::new();
        for (d, rec) in &dirs {
            if *rec {
                specs.push([b":(literal)", &d[..]].concat());
            } else if d.is_empty() {
                // The root's own entries, one by one (a folder as itself, not
                // all below): a `*` there makes git look through every folder
                // for untracked files (1.5 s on Chromium).
                let mut present = HashSet::new();
                for e in std::fs::read_dir(OsStr::from_bytes(&r.root)).ok()? {
                    let e = e.ok()?;
                    let name = e.file_name();
                    if name.as_bytes() == b".git" {
                        continue;
                    }
                    specs.push(match e.file_type().is_ok_and(|t| t.is_dir()) {
                        true => [b":(glob)", &glob_escape(name.as_bytes())[..]].concat(),
                        false => [b":(literal)", name.as_bytes()].concat(),
                    });
                    present.insert(name.as_bytes().to_vec());
                }
                if specs.is_empty() {
                    return self.read_all(r);
                }
                // Compare root names here: ls-files --deleted can stat the
                // entire worktree. Staged deletions are gone from the index.
                let index = self.run(&r.root, &root_index_args(), &[])?;
                let missing = index.split(|&b| b == 0).filter(|p| !p.is_empty() && !present.contains(*p));
                let staged = s.files.iter().filter(|(p, b)| **b & DELETED != 0 && !p.contains(&b'/')).map(|(p, _)| &p[..]);
                for p in missing.chain(staged) {
                    specs.push([b":(literal)", p].concat());
                }
            } else {
                specs.push([b":(glob)", &glob_escape(d)[..], b"/*"].concat());
            }
        }
        // `.git` changed: the files staged now or before, by what the index
        // holds against HEAD and what the snapshot says (a file staged
        // again, `git add` after more edits, stays staged but its worktree
        // is no longer modified); your commits again if HEAD moved.
        if head {
            let cached = self.run(&r.root, &["diff", "--cached", "--name-only", "-z", "--no-ext-diff", "--no-textconv"], &[])?;
            let now: HashSet<&[u8]> = cached.split(|&b| b == 0).filter(|p| !p.is_empty()).collect();
            let was: HashSet<&[u8]> = s.files.iter().filter(|(_, b)| **b & STAGED != 0).map(|(p, _)| &p[..]).collect();
            specs.extend(now.union(&was).map(|p| [b":(literal)", *p].concat()));
            let h = self.head(&r.root);
            if h != s.head {
                (s.history, s.at) = self.history_of(&r.root);
                s.head = h;
            }
        }
        if specs.is_empty() {
            return Some(s);
        }
        let restaged: BTreeSet<Vec<u8>> = specs.iter().filter_map(|s| s.strip_prefix(b":(literal)")).map(<[u8]>::to_vec).collect();
        // A directory mark this read will drop has to be asked about, or an untracked
        // folder under it (which `:(glob)dir/*` does not re-report) disappears with the mark.
        for d in s.dirs.keys() {
            if !d.is_empty() && !restaged.contains(&d[..]) && dir_mark_drops(d, &dirs, &restaged) {
                specs.push([b":(literal)", &d[..]].concat());
            }
        }
        let found = parse(&self.run(&r.root, &status_args(), &specs)?);
        Some(apply_status(&s, &dirs, &restaged, found))
    }

    /// See `Snap::history`. By author time (a rebase isn't new work), as
    /// `user.email`; none without one.
    fn history_of(&self, root: &[u8]) -> (HashMap<Box<[u8]>, f32>, u32) {
        let (mut out, now) = (HashMap::new(), fsearch::query::now_secs());
        let me = self.run(root, &["config", "user.email"], &[]).map(|e| String::from_utf8_lossy(&e).trim().to_string());
        let Some(me) = me.filter(|e| !e.is_empty()) else { return (out, now) };
        let author = format!("--author=<{me}>");
        let args = ["log", "-F", &author, "--since=60.days", "-n", "1000", "--no-merges", "--name-only", "-z", "--format=%x00%at"];
        let log = self.run(root, &args, &[]).unwrap_or_default();
        // An empty NUL field introduces each timestamp. Git puts one
        // newline before the first path, which may itself start with one.
        let mut fields = log.split(|&b| b == 0).peekable();
        while let Some(field) = fields.next() {
            if !field.is_empty() {
                continue;
            }
            let Some(time) = fields.next() else { break };
            let mut files = Vec::new();
            while let Some(f) = fields.next_if(|f| !f.is_empty()) {
                files.push(if files.is_empty() { f.strip_prefix(b"\n").unwrap_or(f) } else { f });
            }
            let Some(t) = std::str::from_utf8(time).ok().and_then(|s| s.parse().ok()) else { continue };
            if files.len() > 50 {
                continue;
            }
            let w = decay(now.saturating_sub(t));
            for f in files {
                *out.entry(f.into()).or_insert(0.0) += w;
            }
        }
        (out, now)
    }

    /// Run git in `root` (never taking its locks, nor running a program the
    /// repo's config names: no fsmonitor hook, no signature checks, nothing
    /// fetched from a remote; below normal priority, killed after
    /// GIT_TIMEOUT); its output if it succeeded.
    fn run(&self, root: &[u8], args: &[&str], specs: &[Vec<u8>]) -> Option<Vec<u8>> {
        self.run_code(root, args, specs).filter(|(_, code)| *code == Some(0)).map(|(out, _)| out)
    }

    /// `run`, with git's exit code (None: a signal ended it).
    fn run_code(&self, root: &[u8], args: &[&str], specs: &[Vec<u8>]) -> Option<(Vec<u8>, Option<i32>)> {
        let mut c = std::process::Command::new(self.bin.as_ref()?);
        c.arg("-C").arg(OsStr::from_bytes(root));
        let safe = ["-c", "core.fsmonitor=false", "-c", "log.showSignature=false"];
        c.args(["--no-optional-locks", "-c", "core.quotePath=false", "-c", "core.preloadIndex=false"]).args(safe).args(args);
        if !specs.is_empty() {
            c.arg("--").args(specs.iter().map(|s| OsStr::from_bytes(s)));
        }
        c.env("GIT_OPTIONAL_LOCKS", "0").env("GIT_TERMINAL_PROMPT", "0");
        // A partial clone fetches the objects it lacks: not here. Older gits
        // don't know the first, but the second allows no transport: a word
        // there would allow the helper of that name, which the repo's config
        // can define (as an alias), and an empty list the one with no name;
        // none has a slash in its name.
        c.env("GIT_NO_LAZY_FETCH", "1").env("GIT_ALLOW_PROTOCOL", "/");
        c.stdin(std::process::Stdio::null()).stderr(std::process::Stdio::null()).stdout(std::process::Stdio::piped());
        unsafe {
            c.pre_exec(|| {
                libc::setpriority(libc::PRIO_PROCESS, 0, 10);
                Ok(())
            });
        }
        output(c, GIT_TIMEOUT)
    }
}

/// What `c`, in a process group of its own, printed, and its exit code;
/// None if it (or what it started) hadn't closed its output by `timeout`, or
/// reading that failed.
fn output(mut c: std::process::Command, timeout: Duration) -> Option<(Vec<u8>, Option<i32>)> {
    c.process_group(0);
    let mut child = c.spawn().ok()?;
    RUNNING.store(child.id() as i32, Ordering::Relaxed);
    let stdout = child.stdout.take()?;
    // Read on another thread, so a git that hangs is killed, with whatever
    // it started that holds the pipe too, before it is waited for (its pid
    // can't have been reused).
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(read_all_of(stdout));
    });
    let out = rx.recv_timeout(timeout).ok().flatten();
    // Before it's waited for: a signal must never find a reaped pid here.
    RUNNING.store(0, Ordering::Relaxed);
    if out.is_none() {
        unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
    }
    let code = child.wait().ok()?.code();
    Some((out?, code))
}

/// All `r` holds; None if reading it fails, not the part read by then.
fn read_all_of(mut r: impl std::io::Read) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    r.read_to_end(&mut out).ok()?;
    Some(out)
}

/// A pathspec covers `p` (a file, or a directory mark without its slash).
/// A non-recursive spec covers the directory itself, not only its children.
fn covers(p: &[u8], dirs: &HashMap<Vec<u8>, bool>) -> bool {
    let parent = &p[..p.iter().rposition(|&b| b == b'/').unwrap_or(0)];
    dirs.iter().any(
        |(d, rec)| {
            if *rec { d.is_empty() || p == &d[..] || p.starts_with(&[&d[..], b"/"].concat()) } else { parent == &d[..] || p == &d[..] }
        },
    )
}

/// A directory mark this update will drop, so status must be asked about it again.
fn dir_mark_drops(p: &[u8], dirs: &HashMap<Vec<u8>, bool>, restaged: &BTreeSet<Vec<u8>>) -> bool {
    if covers(p, dirs) || restaged.contains(p) {
        return true;
    }
    // All descendants are adjacent in byte order. Seek once per mark
    // instead of scanning every staged path for each directory.
    let prefix = [p, b"/"].concat();
    restaged.range(prefix.clone()..).next().is_some_and(|r| r.starts_with(&prefix))
}

/// Merge one status read into `old`: drop what the pathspecs covered, keep the rest, insert `found`.
fn apply_status(old: &Snap, dirs: &HashMap<Vec<u8>, bool>, restaged: &BTreeSet<Vec<u8>>, found: impl IntoIterator<Item = (Vec<u8>, u8)>) -> Snap {
    let mut s = old.clone();
    s.files.retain(|p, _| !covers(p, dirs) && !restaged.contains(&p[..]));
    s.dirs.retain(|p, _| !dir_mark_drops(p, dirs, restaged));
    for (path, bits) in found {
        insert(&mut s, path, bits);
    }
    s
}

fn root_index_args() -> [&'static str; 4] {
    ["ls-files", "-z", "--", ":(glob)*"]
}

fn status_args() -> [&'static str; 6] {
    ["status", "--porcelain=v2", "-z", "--ignored=traditional", "--untracked-files=normal", "--ignore-submodules=all"]
}

fn insert(s: &mut Snap, path: Vec<u8>, bits: u8) {
    match path.strip_suffix(b"/") {
        Some(d) => s.dirs.insert(d.into(), bits),
        None => s.files.insert(path.into(), bits),
    };
}

/// `git status --porcelain=v2 -z` as (path, status bits); folders end in `/`.
fn parse(out: &[u8]) -> HashMap<Vec<u8>, u8> {
    let mut v = HashMap::new();
    let mut recs = out.split(|&b| b == 0);
    while let Some(rec) = recs.next() {
        let field = |n: usize| rec.splitn(n + 1, |&b| b == b' ').nth(n);
        let (path, bits) = match rec.first() {
            Some(b'1') => (field(8), xy(rec)),
            Some(b'2') => {
                recs.next(); // the original path
                (field(9), xy(rec))
            }
            Some(b'u') => (field(10), CONFLICT),
            Some(b'?') => (rec.get(2..), UNTRACKED),
            Some(b'!') => (rec.get(2..), IGNORED),
            _ => (None, 0),
        };
        if let Some(p) = path.filter(|p| !p.is_empty()) {
            // A staged deletion and its replacement have separate records.
            *v.entry(p.to_vec()).or_default() |= bits;
        }
    }
    v
}

/// The bits of an ordinary or renamed entry's XY field.
fn xy(rec: &[u8]) -> u8 {
    let (x, y) = (rec.get(2).copied().unwrap_or(b'.'), rec.get(3).copied().unwrap_or(b'.'));
    let staged = match x {
        b'M' | b'T' => STAGED,
        b'A' => STAGED | ADDED,
        b'D' => STAGED | DELETED,
        b'R' | b'C' => STAGED | RENAMED,
        _ => 0,
    };
    let work = match y {
        b'M' | b'T' => MODIFIED,
        b'A' => ADDED, // git add -N
        b'D' => DELETED,
        _ => 0,
    };
    staged | work
}

fn glob_escape(p: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(p.len());
    for &b in p {
        if matches!(b, b'*' | b'?' | b'[' | b']' | b'\\') {
            out.push(b'\\');
        }
        out.push(b);
    }
    out
}

/// A git that runs without asking: not /usr/bin/git's stub, which pops up
/// an installer when the developer tools are missing.
fn git_bin() -> Option<std::path::PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let dirs = std::env::split_paths(&path).filter(|d| d != std::path::Path::new("/usr/bin"));
    dirs.chain(["/Library/Developer/CommandLineTools/usr/bin".into(), "/Applications/Xcode.app/Contents/Developer/usr/bin".into()])
        .map(|d| d.join("git"))
        .find(|g| g.is_file())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_worker_releases_the_last_git_handle() {
        let git = Git::new("/h");
        let weak = Arc::downgrade(&git);
        drop(git);
        let until = Instant::now() + Duration::from_secs(1);
        while weak.strong_count() != 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn staged_deletion_and_untracked_replacement_coexist() {
        let Some((d, git)) = test_repo("replacement") else { return };
        git(&["rm", "--cached", "-f", "a.txt"]);
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let snapshot = g.read_all(&r).unwrap();
        std::fs::remove_dir_all(d).unwrap();
        assert_eq!(snapshot.status(b"a.txt"), STAGED | DELETED | UNTRACKED);
    }

    #[test]
    fn root_index_lists_present_and_missing_files_without_descendants() {
        let Some((d, git)) = test_repo("root-index") else { return };
        std::fs::create_dir(d.join("dir")).unwrap();
        std::fs::write(d.join("dir/nested"), "nested").unwrap();
        std::fs::write(d.join("present"), "present").unwrap();
        git(&["add", "."]);
        std::fs::remove_file(d.join("a.txt")).unwrap();
        let names = git(&root_index_args());
        std::fs::remove_dir_all(d).unwrap();
        assert_eq!(names, b"a.txt\0present\0");
    }

    #[test]
    fn root_refresh_finds_missing_tracked_files_beside_siblings() {
        let Some((d, git)) = test_repo("root-deleted") else { return };
        std::fs::write(d.join("a.txt"), "one\n").unwrap();
        std::fs::write(d.join("sibling"), "two").unwrap();
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let before = g.read_all(&r).unwrap();
        std::fs::remove_file(d.join("a.txt")).unwrap();
        let deleted = g.update(&r, &before, root_changed(), false).unwrap();
        git(&["add", "-u"]);
        let staged = g.read_all(&r).unwrap();
        let refreshed = g.update(&r, &staged, root_changed(), false).unwrap();
        std::fs::remove_dir_all(d).unwrap();
        assert_eq!(deleted.status(b"a.txt"), DELETED);
        assert_eq!(refreshed.status(b"a.txt"), STAGED | DELETED);
    }

    #[test]
    fn empty_root_forgets_untracked_files() {
        let Some((d, git)) = test_repo("empty-root") else { return };
        git(&["rm", "-q", "-f", "a.txt"]);
        git(&["commit", "-q", "-m", "empty tree"]);
        std::fs::write(d.join("new"), "hello").unwrap();
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let before = g.read_all(&r).unwrap();
        assert_eq!(before.status(b"new"), UNTRACKED);
        std::fs::remove_file(d.join("new")).unwrap();
        let after = g.update(&r, &before, root_changed(), false).unwrap();
        std::fs::remove_dir_all(d).unwrap();
        assert!(after.files.is_empty());
    }

    #[test]
    fn intent_to_add_is_a_worktree_change() {
        let Some((d, git)) = test_repo("intent") else { return };
        std::fs::write(d.join("new"), "hello").unwrap();
        git(&["add", "-N", "new"]);
        let changes = parse(&git(&status_args()));
        std::fs::remove_dir_all(d).unwrap();
        let bits = changes[b"new".as_slice()];
        assert!(Sel::Modified.test(Some(bits)));
        assert!(!Sel::Staged.test(Some(bits)));
        assert_eq!(word(bits), Some("added"));
    }

    #[test]
    fn history_keeps_raw_names() {
        let Some((d, git)) = test_repo("history") else { return };
        git(&["config", "user.email", "t@example.com"]);
        let names = ["\nfirst", "café\tfile", "with\"quote", "back\\slash"];
        for name in names {
            std::fs::write(d.join(name), "test").unwrap();
        }
        git(&["add", "."]);
        git(&["commit", "-q", "-m", "two"]);
        git(&["commit", "--allow-empty", "-q", "-m", "empty"]);
        let (history, _) = Git::new("/nonexistent-fsearch-home").history_of(d.as_os_str().as_bytes());
        std::fs::remove_dir_all(d).unwrap();
        for name in names {
            assert!(history.contains_key(name.as_bytes()), "{name:?}");
        }
        assert_eq!(history.len(), 5);
        assert!(history[b"a.txt".as_slice()] > 1.0);
    }

    #[test]
    fn parses_status() {
        let out = b"1 .M N... 100644 100644 100644 a b src/main.rs\x001 A. N... 0 100644 100644 a b new.rs\x002 R. N... 100644 100644 100644 a b R100 to.rs\x00from.rs\x00u UU N... 1 2 3 4 a b c x.rs\x00? junk/\x00! target/\x00";
        let v = parse(out);
        let get = |p: &[u8]| v.get(p).copied();
        assert_eq!(get(b"src/main.rs"), Some(MODIFIED));
        assert_eq!(get(b"new.rs"), Some(STAGED | ADDED));
        assert_eq!(get(b"to.rs"), Some(STAGED | RENAMED));
        assert_eq!(get(b"from.rs"), None);
        assert_eq!(get(b"x.rs"), Some(CONFLICT));
        assert_eq!(get(b"junk/"), Some(UNTRACKED));
        let mut s = Snap::default();
        for (p, b) in v {
            insert(&mut s, p, b);
        }
        assert_eq!(s.status(b"target/debug/x"), IGNORED);
        assert_eq!(s.status(b"junk/a/b.txt"), UNTRACKED);
        assert_eq!(s.status(b"src/lib.rs"), 0);
        assert_eq!(s.status(b".git/config"), IGNORED);
        assert_eq!(Sel::parse("m"), Some(Sel::Modified));
        assert_eq!(Sel::parse("c"), Some(Sel::Clean));
        assert!(Sel::Modified.test(Some(UNTRACKED)) && !Sel::Modified.test(Some(IGNORED)) && !Sel::Clean.test(None));
    }

    #[test]
    fn recursive_change_discovers_new_nested_repo() {
        if git_bin().is_none() {
            return;
        }
        let d = std::env::temp_dir().join(format!("fsearch-nested-{}", std::process::id()));
        let sub = d.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let file = sub.join("file");
        let g = Git::new("/nonexistent");
        assert!(g.repo(file.as_os_str().as_bytes()).is_none());
        std::fs::create_dir(sub.join(".git")).unwrap();
        g.changed(&[(d.as_os_str().as_bytes(), true)]);
        let repo = g.repo(file.as_os_str().as_bytes());
        std::fs::remove_dir_all(&d).unwrap();
        assert_eq!(repo.as_ref().map(|r| r.root.as_slice()), Some(sub.as_os_str().as_bytes()));
    }

    #[test]
    fn recursive_events_preserve_unrelated_cached_folders() {
        let g = Git::new("/nonexistent");
        for p in ["/a", "/a/b", "/ab", "/other"] {
            g.dirs.lock().unwrap().insert(p.as_bytes().to_vec(), None);
        }
        g.changed(&[(b"/a", true)]);
        let memo = g.dirs.lock().unwrap();
        assert_eq!(memo.len(), 2);
        assert!(memo.contains_key(b"/ab".as_slice()) && memo.contains_key(b"/other".as_slice()));
        drop(memo);
        g.changed(&[(b"/", true)]);
        assert!(g.dirs.lock().unwrap().is_empty());
    }

    #[test]
    fn changes_below() {
        let g = Git::new("/nonexistent");
        let r = g.add(b"/p/repo");
        // Queued already: the worker never takes what's pending here.
        r.queued.store(true, Ordering::Relaxed);
        let pending = || {
            let (dirs, head) = std::mem::take(&mut *r.pending.lock().unwrap());
            (dirs.into_iter().collect::<Vec<_>>(), head)
        };
        g.changed(&[(&b"/p/repo/src"[..], false)]);
        assert_eq!(pending(), (vec![(b"src".to_vec(), false)], false));
        g.changed(&[(&b"/p/repo/src"[..], true)]);
        assert_eq!(pending(), (vec![(b"src".to_vec(), true)], false), "and all below");
        g.changed(&[(&b"/p"[..], true), (&b"/p/re"[..], true)]);
        assert_eq!(pending(), (vec![(Vec::new(), true)], false), "a folder above the repo: all of it");
        g.changed(&[(&b"/"[..], true)]);
        assert_eq!(pending(), (vec![(Vec::new(), true)], false), "FSEvents lost track of /");
        g.changed(&[(&b"/p/repo/.git"[..], false)]);
        assert_eq!(pending(), (Vec::new(), true));
    }

    /// A repo whose status was deliberately not read is unknown, not clean.
    #[test]
    fn untrusted_snapshot_is_unknown() {
        if git_bin().is_none() {
            return;
        }
        let d = std::env::temp_dir().join(format!("fsearch-untrusted-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join(".git")).unwrap();
        let d = d.canonicalize().unwrap();
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let snap = Snap { untrusted: true, ..Snap::default() };
        *r.snap.write().unwrap() = Some(Arc::new(snap));
        let file = [d.as_os_str().as_bytes(), b"/a.rs"].concat();
        assert_eq!(g.status(&file), None);
        *r.snap.write().unwrap() = Some(Arc::new(Snap::default()));
        assert_eq!(g.status(&file), Some(0));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A directory git no longer reports is not left marked, including the
    /// folder a non-recursive event named and a folder above a restaged file.
    #[test]
    fn stale_directory_marks_drop() {
        let mut old = Snap::default();
        insert(&mut old, b"newlib/".to_vec(), UNTRACKED);
        insert(&mut old, b"newlib/a".to_vec(), UNTRACKED);
        insert(&mut old, b"src/x.rs".to_vec(), MODIFIED);
        let mut dirs = HashMap::new();
        dirs.insert(b"newlib".to_vec(), false);
        let s = apply_status(&old, &dirs, &BTreeSet::new(), vec![(b"newlib/b".to_vec(), UNTRACKED)]);
        assert!(!s.dirs.contains_key(&b"newlib"[..]), "non-recursive update kept the directory mark");
        assert_eq!(s.files.get(&b"newlib/a"[..]), None);
        assert_eq!(s.files.get(&b"newlib/b"[..]), Some(&UNTRACKED));
        assert_eq!(s.files.get(&b"src/x.rs"[..]), Some(&MODIFIED));

        let mut old = Snap::default();
        insert(&mut old, b"newlib/".to_vec(), UNTRACKED);
        insert(&mut old, b"other/".to_vec(), UNTRACKED);
        let restaged = BTreeSet::from([b"newlib/a".to_vec()]);
        assert!(dir_mark_drops(b"newlib", &HashMap::new(), &restaged));
        let s = apply_status(&old, &HashMap::new(), &restaged, vec![(b"newlib/b".to_vec(), UNTRACKED)]);
        assert!(!s.dirs.contains_key(&b"newlib"[..]), "ancestor of a restaged path");
        assert_eq!(s.dirs.get(&b"other"[..]), Some(&UNTRACKED));
        assert_eq!(s.files.get(&b"newlib/b"[..]), Some(&UNTRACKED));
    }

    /// A repo in the temp folder with a changed file, and a runner of git in
    /// it that takes nothing from the user's own config.
    fn test_repo(name: &str) -> Option<(std::path::PathBuf, impl Fn(&[&str]) -> Vec<u8>)> {
        let bin = git_bin()?;
        let d = std::env::temp_dir().join(format!("fsearch-git-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let d = d.canonicalize().unwrap();
        let at = d.clone();
        let git = move |args: &[&str]| {
            let mut c = std::process::Command::new(&bin);
            c.arg("-C").arg(&at).args(["-c", "user.name=t", "-c", "user.email=t@example.com"]).args(args);
            let o = c.env("GIT_CONFIG_GLOBAL", "/dev/null").env("GIT_CONFIG_SYSTEM", "/dev/null").output().unwrap();
            assert!(o.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&o.stderr));
            o.stdout
        };
        git(&["init", "-q"]);
        std::fs::write(d.join("a.txt"), "one\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-q", "-m", "one"]);
        std::fs::write(d.join("a.txt"), "changed\n").unwrap();
        Some((d, git))
    }

    /// A shell command that leaves `mark` behind, then passes its input on.
    fn leaves(mark: &std::path::Path) -> String {
        format!("touch '{}'; cat", mark.display())
    }

    /// The root folder changed, not all below it.
    fn root_changed() -> HashMap<Vec<u8>, bool> {
        HashMap::from([(Vec::new(), false)])
    }

    /// A command out of time goes with what it started: a helper left behind
    /// would run on, holding the pipe and the thread reading it.
    #[test]
    fn timeout_kills_the_whole_group() {
        let pid = std::env::temp_dir().join(format!("fsearch-git-group-{}", std::process::id()));
        let _ = std::fs::remove_file(&pid);
        let mut c = std::process::Command::new("/bin/sh");
        c.arg("-c").arg(format!("sleep 20 & echo $! > '{}'; wait", pid.display())).stdout(std::process::Stdio::piped());
        assert!(output(c, Duration::from_secs(1)).is_none());
        let helper: i32 = std::fs::read_to_string(&pid).unwrap().trim().parse().unwrap();
        let _ = std::fs::remove_file(&pid);
        // (Reaped by launchd, a moment after it dies.)
        let gone = (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            unsafe { libc::kill(helper, 0) != 0 }
        });
        assert!(gone, "the helper outlived the timeout");
    }

    /// An ordinary repo is read, whole and folder by folder.
    #[test]
    fn plain_repo_is_read() {
        let Some((d, _git)) = test_repo("plain") else { return };
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let s = g.read_all(&r).unwrap();
        let again = g.update(&r, &s, root_changed(), false).unwrap();
        let _ = std::fs::remove_dir_all(&d);
        assert!(!s.untrusted && s.status(b"a.txt") == MODIFIED);
        assert!(!again.untrusted && again.status(b"a.txt") == MODIFIED);
    }

    /// A filter named only in the worktree's own config, or a file that
    /// includes, runs in `git status` like one in `.git/config`.
    #[test]
    fn worktree_filters_are_untrusted() {
        let Some((d, git)) = test_repo("worktree") else { return };
        let (mark, inc) = (d.join(".git/ran"), d.join(".git/inc"));
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let before = g.read_all(&r).unwrap();
        std::fs::write(d.join(".gitattributes"), "* filter=x\n").unwrap();
        git(&["config", "-f", inc.to_str().unwrap(), "filter.x.clean", &leaves(&mark)]);
        git(&["config", "extensions.worktreeConfig", "true"]);
        git(&["config", "--worktree", "include.path", inc.to_str().unwrap()]);
        let s = g.read_all(&r).unwrap();
        // One folder's change checks too: an included file can change with
        // no event in `.git`.
        let after = g.update(&r, &before, root_changed(), false).unwrap();
        let ran = mark.exists();
        let _ = std::fs::remove_dir_all(&d);
        assert!(!ran, "the repo's filter ran");
        assert!(s.untrusted && after.untrusted);
    }

    /// A config that can't be checked hasn't passed.
    #[test]
    fn unreadable_config_is_untrusted() {
        let Some((d, _git)) = test_repo("badconfig") else { return };
        std::fs::write(d.join(".git/config"), "[core\n").unwrap();
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let s = g.read_all(&r);
        let _ = std::fs::remove_dir_all(&d);
        assert!(s.is_some_and(|s| s.untrusted));
    }

    /// A git that exits well but prints nothing, or only part of its answer,
    /// hasn't shown that the repo's config names no filter.
    #[test]
    fn incomplete_config_is_untrusted() {
        use std::os::unix::fs::PermissionsExt;
        let sh = std::env::temp_dir().join(format!("fsearch-git-fake-{}", std::process::id()));
        let work = Mutex::new(std::sync::mpsc::channel().0);
        let g = Git { home: Vec::new(), bin: Some(sh.clone()), repos: Mutex::default(), dirs: Mutex::default(), work };
        let trusted = |out: &str| {
            std::fs::write(&sh, format!("#!/bin/sh\nprintf '{out}'\n")).unwrap();
            std::fs::set_permissions(&sh, std::fs::Permissions::from_mode(0o755)).unwrap();
            g.trusted(b"/")
        };
        let x = r"filter.x.clean\ncat\000";
        let whole = [format!(r"global\000{x}"), format!(r"system\000{x}global\000{x}"), format!(r"global\000{x}local\000{x}")];
        let cut = ["", "global", r"global\000", r"global\000filter.x.cl"].map(trusted);
        let whole = whole.map(|out| trusted(&out));
        let _ = std::fs::remove_file(&sh);
        assert_eq!(whole, [true, true, false]);
        assert_eq!(cut, [false; 4]);
    }

    /// Output cut short by a read error is no output.
    #[test]
    fn failed_read_is_no_output() {
        struct Fails(bool);
        impl std::io::Read for Fails {
            fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
                if std::mem::replace(&mut self.0, true) {
                    return Err(std::io::Error::other("cut short"));
                }
                b[0] = b'x';
                Ok(1)
            }
        }
        assert_eq!(read_all_of(&b"all of it"[..]).as_deref(), Some(&b"all of it"[..]));
        assert_eq!(read_all_of(Fails(false)), None);
    }

    /// A git too old for GIT_NO_LAZY_FETCH runs no transport either, not even
    /// a remote helper the repo's config defines, named "none" or nothing.
    #[test]
    fn older_gits_allow_no_transport() {
        use std::os::unix::fs::PermissionsExt;
        let Some((d, git)) = test_repo("oldgit") else { return };
        let (old, mark) = (d.join(".git/oldgit"), d.join(".git/ran"));
        std::fs::write(&old, format!("#!/bin/sh\nunset GIT_NO_LAZY_FETCH\nexec '{}' \"$@\"\n", git_bin().unwrap().display())).unwrap();
        std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o755)).unwrap();
        for name in ["none", ""] {
            git(&["config", &format!("alias.remote-{name}"), &format!("!touch '{}'; false", mark.display())]);
        }
        let tree = String::from_utf8(git(&["rev-parse", "HEAD^{tree}"])).unwrap();
        std::fs::remove_file(d.join(".git/objects").join(&tree[..2]).join(tree[2..].trim())).unwrap();
        git(&["config", "core.repositoryFormatVersion", "1"]);
        git(&["config", "extensions.partialClone", "origin"]);
        git(&["config", "remote.origin.promisor", "true"]);
        let work = Mutex::new(std::sync::mpsc::channel().0);
        let g = Git { home: Vec::new(), bin: Some(old.clone()), repos: Mutex::default(), dirs: Mutex::default(), work };
        let ran = [("none::x", "none"), ("::x", "")].map(|(url, allow)| {
            git(&["config", "remote.origin.url", url]);
            // Allowed, the helper does run: that is what is kept out here.
            let _ = std::process::Command::new(&old).arg("-C").arg(&d).args(status_args()).env("GIT_ALLOW_PROTOCOL", allow).output();
            let allowed = std::fs::remove_file(&mark).is_ok();
            let _ = g.run(d.as_os_str().as_bytes(), &status_args(), &[]);
            (url, allowed, std::fs::remove_file(&mark).is_ok())
        });
        let _ = std::fs::remove_dir_all(&d);
        assert!(ran.iter().all(|r| r.1), "nothing here makes git fetch: {ran:?}");
        assert!(ran.iter().all(|r| !r.2), "a remote helper ran: {ran:?}");
    }

    /// An object missing from a partial clone isn't fetched: that would run
    /// the program the repo names for its remote.
    #[test]
    fn missing_objects_are_not_fetched() {
        let Some((d, git)) = test_repo("promisor") else { return };
        let mark = d.join(".git/ran");
        let tree = String::from_utf8(git(&["rev-parse", "HEAD^{tree}"])).unwrap();
        std::fs::remove_file(d.join(".git/objects").join(&tree[..2]).join(tree[2..].trim())).unwrap();
        git(&["config", "core.repositoryFormatVersion", "1"]);
        git(&["config", "extensions.partialClone", "origin"]);
        git(&["config", "remote.origin.promisor", "true"]);
        git(&["config", "remote.origin.url", d.to_str().unwrap()]);
        git(&["config", "remote.origin.uploadpack", &format!("touch '{}'; false", mark.display())]);
        // A plain git status does fetch it: that is what is kept out here.
        let _ = std::process::Command::new(git_bin().unwrap()).arg("-C").arg(&d).args(status_args()).output();
        let fetches = std::fs::remove_file(&mark).is_ok();
        let g = Git::new("/nonexistent-fsearch-home");
        let r = g.add(d.as_os_str().as_bytes());
        let _ = g.read_all(&r);
        let ran = mark.exists();
        let _ = std::fs::remove_dir_all(&d);
        assert!(fetches, "nothing here makes git fetch");
        assert!(!ran, "the repo's uploadpack ran");
    }

    #[test]
    fn whole_disk_includes_known_repos() {
        let g = Git::new("/nonexistent-fsearch-home");
        g.add(b"/p/app");
        g.add(b"/p/apple/tools");
        assert_eq!(g.known_under(b"/").len(), 2);
        assert_eq!(g.known_under(b"/p/app").len(), 1);
        assert_eq!(g.known_under(b"/p/").len(), 2);
    }

    #[test]
    fn restaged_file_replaces_directory_mark() {
        let mut old = Snap::default();
        for i in 0..3000 {
            insert(&mut old, format!("dir{i}/").into_bytes(), UNTRACKED);
        }
        let restaged = (0..3000).map(|i| if i % 2 == 0 { format!("dir{i}/file") } else { format!("dir{i}") }.into_bytes()).collect();
        let s = apply_status(&old, &HashMap::new(), &restaged, vec![(b"dir1".to_vec(), STAGED)]);
        assert!(s.dirs.is_empty());
        assert_eq!(s.status(b"dir1"), STAGED);
    }
}
