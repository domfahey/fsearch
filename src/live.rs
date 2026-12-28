//! The index as it is right now: the immutable base, a bitset of base
//! entries that are gone, and a small overlay of entries added since.
//!
//! Every FSEvents directory event is handled the same way: list that one
//! directory and diff it against what we have. The diff is idempotent, so
//! replaying history, duplicate events, and events that race a compaction
//! are all harmless.

use crate::index::{Index, enc_size};
use crate::walk::{self, FLAG_MOUNT, KIND_DIR, Listing, NONE, RawEnt};
use std::collections::{BTreeMap, HashMap};

// A mount hides the old subtree. Unmounting exposes a folder to scan again.
const STRUCTURAL: u8 = 3 | FLAG_MOUNT;

#[derive(Clone, Copy)]
pub struct OEnt {
    pub kind: u8,
    pub size: u64,
    pub mtime: u32,
    /// `index::name_mask` of the entry's name, so a search rejects most of
    /// the overlay with one AND.
    pub mask: u64,
    /// Location prior of the nearest folder the base knows (set on insert).
    pub prior: i8,
    /// Its slot in `Live::flat` (set on insert).
    slot: u32,
}

impl OEnt {
    /// `path` may be the whole path or just the name.
    pub fn new(path: &[u8], kind: u8, size: u64, mtime: u32) -> OEnt {
        let name = &path[path.iter().rposition(|&b| b == b'/').map_or(0, |p| p + 1)..];
        OEnt { kind, size, mtime, mask: crate::index::name_mask(name), prior: 0, slot: 0 }
    }
}

/// The overlay laid out for searches: every entry's name mask in one array
/// to scan (walking the map cost ~7 ns an entry, 0.35 ms a search at 50k
/// entries), its path and value in the same slot. A removed entry's slot
/// is reused; until then its mask is 0, which no name has.
#[derive(Default)]
pub struct Flat {
    pub masks: Vec<u64>,
    pub items: Vec<(Vec<u8>, OEnt)>,
    free: Vec<u32>,
}

impl Flat {
    fn set(&mut self, path: &[u8], e: OEnt) {
        let s = e.slot as usize;
        if s == self.masks.len() {
            self.masks.push(0);
            self.items.push((Vec::new(), e));
        }
        self.masks[s] = e.mask;
        if self.items[s].0 != path {
            self.items[s].0 = path.to_vec();
        }
        self.items[s].1 = e;
    }

    fn clear(&mut self, e: OEnt) {
        self.masks[e.slot as usize] = 0;
        self.items[e.slot as usize].0 = Vec::new();
        self.free.push(e.slot);
    }
}

pub struct Live {
    pub base: Index,
    dead: Vec<u64>,
    pub dead_count: usize,
    pub over: BTreeMap<Vec<u8>, OEnt>,
    /// `over` laid out for searches.
    pub flat: Flat,
    /// Last FSEvents id fully applied.
    pub event_id: u64,
    /// Paths of directories added or removed since last drained; the
    /// content index re-syncs these whole subtrees.
    pub trees: Vec<Vec<u8>>,
    /// The last name search's scored names, reused while you type.
    pub names_cache: crate::query::NameCache,
    /// Wall-clock second up to which every change is known applied.
    pub synced_at: u32,
    /// Overlay folder -> prior of its nearest base folder.
    priors: HashMap<Vec<u8>, i8>,
}

/// What `Live::fetch` read from disk for one folder update.
pub struct Fetched {
    path: Vec<u8>,
    recursive: bool,
    blocked: bool,
    attrs: Option<OEnt>,
    listing: Option<Listing>,
    scans: HashMap<Vec<u8>, Vec<Listing>>,
}

pub enum Applied {
    Done,
    /// The whole disk needs rescanning (history lost at the root).
    Rebuild,
}

impl Live {
    pub fn new(base: Index) -> Live {
        base.prefault();
        Live::lazy(base)
    }

    /// `new` without faulting the index in first: a restart's first search
    /// runs on it as mapped, and `Index::prefault` follows.
    pub fn lazy(base: Index) -> Live {
        let words = base.n.div_ceil(64);
        let event_id = base.event_id;
        let synced_at = base.synced_at;
        Live {
            base,
            dead: vec![0; words],
            dead_count: 0,
            over: BTreeMap::new(),
            flat: Flat::default(),
            event_id,
            trees: Vec::new(),
            names_cache: Default::default(),
            synced_at,
            priors: HashMap::new(),
        }
    }

    /// Put an entry in the overlay, stamping the prior it ranks with.
    fn put(&mut self, path: Vec<u8>, mut e: OEnt) {
        let cut = path.iter().rposition(|&b| b == b'/').unwrap_or(0);
        e.prior = match self.priors.get(&path[..cut]) {
            Some(&p) => p,
            None => {
                let mut up = &path[..cut];
                let mut prior = 0;
                while !up.is_empty() {
                    if let Some(d) = self.base.lookup_exact(up).and_then(|e| self.base.dir_of(e)) {
                        prior = self.base.dir_prior()[d as usize];
                        break;
                    }
                    up = &up[..up.iter().rposition(|&b| b == b'/').unwrap_or(0)];
                }
                self.priors.insert(path[..cut].to_vec(), prior);
                prior
            }
        };
        e.slot = match self.over.get(&path) {
            Some(old) => old.slot,
            None => self.flat.free.pop().unwrap_or(self.flat.masks.len() as u32),
        };
        self.flat.set(&path, e);
        self.over.insert(path, e);
    }

    #[inline]
    pub fn is_dead(&self, i: u32) -> bool {
        self.dead[i as usize >> 6] & (1 << (i & 63)) != 0
    }

    fn kill(&mut self, i: u32) {
        let w = &mut self.dead[i as usize >> 6];
        if *w & (1 << (i & 63)) == 0 {
            *w |= 1 << (i & 63);
            self.dead_count += 1;
        }
    }

    fn kill_subtree(&mut self, e: u32) {
        self.kill(e);
        if let Some(d) = self.base.dir_of(e) {
            let (a, b) = (self.base.dir_start(d as usize), self.base.dir_end(d as usize));
            for i in a..b {
                self.kill(i);
            }
        }
    }

    fn drop_over_subtree(&mut self, path: &[u8]) {
        self.priors.remove(path);
        if let Some(o) = self.over.remove(path) {
            self.flat.clear(o);
        }
        let (lo, hi) = subtree_bounds(path);
        let keys: Vec<Vec<u8>> = self.over.range(lo..hi).map(|(k, _)| k.clone()).collect();
        for k in keys {
            self.priors.remove(&k);
            if let Some(o) = self.over.remove(&k) {
                self.flat.clear(o);
            }
        }
    }

    /// Alive base entry for a path, if the base has one.
    fn base_alive(&self, path: &[u8]) -> Option<u32> {
        self.base.lookup_exact(path).filter(|&e| !self.is_dead(e))
    }

    fn remove_path(&mut self, path: &[u8]) {
        self.trees.push(path.to_vec());
        if let Some(e) = self.base_alive(path) {
            self.kill_subtree(e);
        }
        self.drop_over_subtree(path);
    }

    /// Bring one directory (or, with `recursive`, its whole subtree) in line
    /// with the disk.
    pub fn apply_dir(&mut self, path: &[u8], recursive: bool) -> Applied {
        let f = self.fetch(path, recursive);
        self.apply(f)
    }

    /// The disk half of `apply_dir`: list the folder (or stat it) and scan
    /// any folder that will be new to the index. Needs only `&self`, so the
    /// caller does this under a read lock and searches keep answering.
    pub fn fetch(&self, path: &[u8], recursive: bool) -> Fetched {
        let p = normalize(path);
        let mut f = Fetched { path: p, recursive, blocked: false, attrs: None, listing: None, scans: HashMap::new() };
        // Not even an lstat inside folders we may not touch.
        if walk::blocked(&f.path) {
            f.blocked = true;
            return f;
        }
        if recursive {
            if f.path != b"/" {
                f.attrs = lstat(&f.path);
                // Flagged as a scan would, so the mounted volume isn't crawled.
                if let Some(a) = f.attrs.as_mut().filter(|a| a.kind & 3 == KIND_DIR && walk::is_mount(&f.path)) {
                    a.kind |= FLAG_MOUNT;
                }
                if f.attrs.is_some_and(|a| a.kind & 3 == KIND_DIR && a.kind & FLAG_MOUNT == 0) {
                    f.scans.insert(f.path.clone(), walk::scan(&f.path, 4));
                }
            }
            return f;
        }
        let Some(listing) = walk::list_one(&f.path) else {
            f.attrs = lstat(&f.path);
            return f;
        };
        // Children that will be added as folders get their subtree scanned now.
        let cur = self.current_children(&f.path);
        for r in &listing.ents {
            if r.kind & 3 != KIND_DIR || r.kind & FLAG_MOUNT != 0 {
                continue;
            }
            let name = &listing.names[r.name_off as usize..][..r.name_len as usize];
            let was_dir = match cur.get(name) {
                Some(Some(c)) => self.base.kind(*c as usize) & STRUCTURAL == KIND_DIR,
                Some(None) => self.over.get(&join(&f.path, name)).is_some_and(|o| o.kind & STRUCTURAL == KIND_DIR),
                None => false,
            };
            if !was_dir {
                let child = join(&f.path, name);
                let ls = walk::scan(&child, 4);
                f.scans.insert(child, ls);
            }
        }
        f.listing = Some(listing);
        f
    }

    /// Children the index holds for `p`: name -> base entry, or None for an
    /// overlay entry.
    fn current_children(&self, p: &[u8]) -> HashMap<Vec<u8>, Option<u32>> {
        let mut cur: HashMap<Vec<u8>, Option<u32>> = HashMap::new();
        if let Some(d) = self.base_alive(p).and_then(|e| self.base.dir_of(e)) {
            for c in self.base.children(d) {
                if !self.is_dead(c as u32) {
                    cur.insert(self.base.name(c).to_vec(), Some(c as u32));
                }
            }
        }
        let (lo, hi) = subtree_bounds(p);
        let plen = lo.len();
        for k in self.over.range(lo..hi).map(|(k, _)| k) {
            if !k[plen..].contains(&b'/') {
                cur.insert(k[plen..].to_vec(), None);
            }
        }
        cur
    }

    /// The memory half of `apply_dir`: diff what `fetch` read into the index.
    pub fn apply(&mut self, mut f: Fetched) -> Applied {
        if f.blocked {
            return Applied::Done;
        }
        let p = std::mem::take(&mut f.path);
        if f.recursive {
            if p == b"/" {
                return Applied::Rebuild;
            }
            // Gone. A directory that is still there but could not be listed keeps its children.
            let Some(attrs) = f.attrs else {
                self.remove_path(&p);
                return Applied::Done;
            };
            if let Some(mut scan) = f.scans.remove(&p) {
                if scan.first().is_some_and(|l| l.failed) {
                    return Applied::Done;
                }
                scan = self.graft_failed(scan, &p);
                self.remove_path(&p);
                self.add_new(p, attrs, Some(scan));
            } else {
                self.remove_path(&p);
                self.add_new(p, attrs, None);
            }
            return Applied::Done;
        }
        let Some(listing) = f.listing else {
            match f.attrs {
                None => self.remove_path(&p),
                Some(now) if now.kind & 3 != KIND_DIR => {
                    // A directory event can arrive before its parent's listing.
                    let old = self.over.get(&p).map(|o| o.kind).or_else(|| self.base_alive(&p).map(|i| self.base.kind(i as usize)));
                    if old.is_some_and(|k| k & 3 == KIND_DIR) {
                        self.remove_path(&p);
                        self.put(p, now);
                    }
                }
                Some(_) => {} // Unreadable directory: keep its children.
            }
            return Applied::Done;
        };
        let mut cur = self.current_children(&p);
        for r in &listing.ents {
            let name = &listing.names[r.name_off as usize..][..r.name_len as usize];
            let child = join(&p, name);
            let now = OEnt::new(name, r.kind, r.size, r.mtime);
            match cur.remove(name) {
                None => {
                    let scan = f.scans.remove(&child);
                    self.add_new(child, now, scan)
                }
                Some(Some(c)) => {
                    let c = c as usize;
                    let was_kind = self.base.kind(c);
                    if was_kind & STRUCTURAL != now.kind & STRUCTURAL {
                        // A folder no more: what was added in it goes too.
                        if was_kind & 3 == KIND_DIR {
                            self.trees.push(child.clone());
                            self.drop_over_subtree(&child);
                        }
                        self.kill_subtree(c as u32);
                        let scan = f.scans.remove(&child);
                        self.add_new(child, now, scan);
                    } else if now.kind & 3 != KIND_DIR
                        && (was_kind != now.kind || self.base.size_raw(c) != enc_size(now.size) || self.base.mtime(c) != now.mtime)
                    {
                        self.kill(c as u32);
                        self.put(child, now);
                    }
                }
                Some(None) => {
                    let old = self.over[&child];
                    if old.kind & STRUCTURAL != now.kind & STRUCTURAL {
                        if old.kind & 3 == KIND_DIR {
                            self.trees.push(child.clone());
                        }
                        self.drop_over_subtree(&child);
                        let scan = f.scans.remove(&child);
                        self.add_new(child, now, scan);
                    } else if (old.kind, old.size, old.mtime) != (now.kind, now.size, now.mtime) {
                        self.put(child, now);
                    }
                }
            }
        }
        for (name, c) in cur {
            let child = join(&p, &name);
            match c {
                Some(c) => {
                    if self.base.kind(c as usize) & 3 == KIND_DIR {
                        self.trees.push(child.clone());
                        self.drop_over_subtree(&child);
                    }
                    self.kill_subtree(c)
                }
                None => {
                    if self.over.get(&child).is_some_and(|o| o.kind & 3 == KIND_DIR) {
                        self.trees.push(child.clone());
                    }
                    self.drop_over_subtree(&child)
                }
            }
        }
        Applied::Done
    }

    /// Replace listings that failed with the children the index already has,
    /// so the rebuild that follows a recursive update puts those children back.
    fn graft_failed(&self, scan: Vec<Listing>, root: &[u8]) -> Vec<Listing> {
        if !scan.iter().any(|l| l.failed) {
            return scan;
        }
        let mut by_id: HashMap<u32, &Listing> = HashMap::with_capacity(scan.len());
        for l in &scan {
            by_id.insert(l.id, l);
        }
        let mut path_of: HashMap<u32, Vec<u8>> = HashMap::new();
        let mut stack = vec![(0u32, root.to_vec())];
        while let Some((id, path)) = stack.pop() {
            path_of.insert(id, path.clone());
            let Some(l) = by_id.get(&id) else { continue };
            for r in &l.ents {
                if r.child != NONE {
                    let name = &l.names[r.name_off as usize..][..r.name_len as usize];
                    stack.push((r.child, join(&path, name)));
                }
            }
        }
        let failed: Vec<u32> = scan.iter().filter(|l| l.failed).map(|l| l.id).collect();
        let mut next = scan.iter().map(|l| l.id).max().unwrap_or(0).saturating_add(1);
        let mut replace: HashMap<u32, Listing> = HashMap::new();
        let mut extra = Vec::new();
        for id in failed {
            let Some(path) = path_of.get(&id) else { continue };
            let mut built = self.listings_from_index(path, id, &mut next);
            if let Some(i) = built.iter().position(|l| l.id == id) {
                replace.insert(id, built.swap_remove(i));
            }
            extra.extend(built);
        }
        let mut out: Vec<Listing> = scan.into_iter().map(|l| replace.remove(&l.id).unwrap_or(l)).collect();
        out.extend(extra);
        out
    }

    /// Listings of what the index holds under `path`, with `path`'s own listing at `id`.
    fn listings_from_index(&self, path: &[u8], id: u32, next: &mut u32) -> Vec<Listing> {
        let mut l = Listing { id, ..Listing::default() };
        let mut more = Vec::new();
        for (name, ent) in self.current_children(path) {
            if name.len() > u16::MAX as usize {
                continue;
            }
            let (kind, size, mtime, descend) = match ent {
                Some(c) => {
                    let k = self.base.kind(c as usize);
                    (k, self.base.size_of(c as usize), self.base.mtime(c as usize), k & 3 == KIND_DIR && k & FLAG_MOUNT == 0)
                }
                None => {
                    let o = &self.over[&join(path, &name)];
                    (o.kind, o.size, o.mtime, o.kind & 3 == KIND_DIR && o.kind & FLAG_MOUNT == 0)
                }
            };
            let child = if descend {
                let c = *next;
                *next += 1;
                more.extend(self.listings_from_index(&join(path, &name), c, next));
                c
            } else {
                NONE
            };
            l.ents.push(RawEnt { name_off: l.names.len() as u32, name_len: name.len() as u16, kind, size, mtime, child });
            l.names.extend_from_slice(&name);
        }
        let mut out = vec![l];
        out.extend(more);
        out
    }

    /// Add an entry and, if it is a directory, its subtree (`scan`, read
    /// ahead by `fetch`; scanned here if missing).
    fn add_new(&mut self, path: Vec<u8>, e: OEnt, scan: Option<Vec<Listing>>) {
        let is_dir = e.kind & 3 == KIND_DIR && e.kind & FLAG_MOUNT == 0;
        self.put(path.clone(), e);
        if !is_dir {
            return;
        }
        self.trees.push(path.clone());
        let ls = scan.unwrap_or_else(|| walk::scan(&path, 4));
        for_each_path(&ls, &path, |p, r| {
            let e = OEnt::new(&p, r.kind, r.size, r.mtime);
            self.put(p, e);
        });
    }

    /// Folders whose listing may have changed since `since` (a wall-clock
    /// second): adding, removing or renaming an entry bumps its folder's
    /// mtime. One lstat per folder, in parallel, under a read lock;
    /// relisting the few that changed is `apply_dir`'s job. This is how lost
    /// FSEvents history is recovered without crawling the whole disk.
    pub fn changed_dirs(&self, since: u32) -> Vec<Vec<u8>> {
        use rayon::prelude::*;
        let idx = &self.base;
        let de = idx.dir_entries();
        let check = |p: &[u8]| !walk::blocked(p) && lstat(p).is_some_and(|o| o.mtime >= since);
        let pool = stat_pool();
        let mut out: Vec<Vec<u8>> = pool.install(|| {
            (1..idx.d)
                .into_par_iter()
                .with_min_len(1024)
                .filter(|&k| !self.is_dead(de.get(k)))
                .map_init(Vec::new, |buf, k| {
                    idx.path(de.get(k) as usize, buf);
                    check(buf).then(|| buf.clone())
                })
                .flatten()
                .collect()
        });
        out.extend(self.over.iter().filter(|(p, o)| o.kind & 3 == KIND_DIR && o.kind & FLAG_MOUNT == 0 && check(p)).map(|(p, _)| p.clone()));
        if lstat(b"/").is_some_and(|o| o.mtime >= since) {
            out.push(b"/".to_vec());
        }
        out.sort();
        out
    }

    /// Everything alive, as listings for Index::build.
    pub fn to_listings(&self) -> Vec<Listing> {
        let mut by_parent: HashMap<&[u8], Vec<(&[u8], OEnt)>> = HashMap::new();
        for (k, v) in &self.over {
            let cut = k.iter().rposition(|&b| b == b'/').unwrap_or(0);
            let parent: &[u8] = if cut == 0 { b"/" } else { &k[..cut] };
            by_parent.entry(parent).or_default().push((&k[cut + 1..], *v));
        }
        let mut out = Vec::new();
        // (base dir id if alive in base, path, listing id)
        let mut stack: Vec<(Option<u32>, Vec<u8>, u32)> = vec![(Some(0), b"/".to_vec(), 0)];
        let mut next = 1u32;
        while let Some((bd, path, id)) = stack.pop() {
            let mut l = Listing { id, ..Listing::default() };
            let mut push = |l: &mut Listing, name: &[u8], kind: u8, size: u64, mtime: u32, child_path: Option<Vec<u8>>, bdir: Option<u32>| {
                let child = match child_path {
                    Some(cp) => {
                        let c = next;
                        next += 1;
                        stack.push((bdir, cp, c));
                        c
                    }
                    None => NONE,
                };
                l.ents.push(RawEnt { name_off: l.names.len() as u32, name_len: name.len() as u16, kind, size, mtime, child });
                l.names.extend_from_slice(name);
            };
            if let Some(d) = bd {
                for c in self.base.children(d) {
                    if self.is_dead(c as u32) {
                        continue;
                    }
                    let name = self.base.name(c);
                    let k = self.base.kind(c);
                    let sub = self.base.dir_of(c as u32);
                    let cp = sub.map(|_| join(&path, &name));
                    push(&mut l, &name, k, self.base.size_of(c), self.base.mtime(c), cp, sub);
                }
            }
            if let Some(kids) = by_parent.get(path.as_slice()) {
                for &(name, o) in kids {
                    let descend = o.kind & 3 == KIND_DIR && o.kind & FLAG_MOUNT == 0;
                    push(&mut l, name, o.kind, o.size, o.mtime, descend.then(|| join(&path, name)), None);
                }
            }
            out.push(l);
        }
        out
    }
}

/// Threads for bulk lstat: path lookups scale further than opens do.
pub fn stat_pool() -> rayon::ThreadPool {
    rayon::ThreadPoolBuilder::new().num_threads(12).start_handler(|_| crate::no_materialize()).build().unwrap()
}

/// Visit every entry of a scan with its full path.
pub fn for_each_path(ls: &[Listing], root: &[u8], mut f: impl FnMut(Vec<u8>, &RawEnt)) {
    let mut by_id: HashMap<u32, &Listing> = HashMap::with_capacity(ls.len());
    for l in ls {
        by_id.insert(l.id, l);
    }
    let mut stack = vec![(0u32, root.to_vec())];
    while let Some((id, path)) = stack.pop() {
        let Some(l) = by_id.get(&id) else { continue };
        for r in &l.ents {
            let p = join(&path, &l.names[r.name_off as usize..][..r.name_len as usize]);
            if r.child != NONE {
                stack.push((r.child, p.clone()));
            }
            f(p, r);
        }
    }
}

pub(crate) fn normalize(path: &[u8]) -> Vec<u8> {
    let mut p = path.to_vec();
    while p.len() > 1 && p.last() == Some(&b'/') {
        p.pop();
    }
    p
}

pub fn join(dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut p = Vec::with_capacity(dir.len() + 1 + name.len());
    p.extend_from_slice(dir);
    if dir != b"/" {
        p.push(b'/');
    }
    p.extend_from_slice(name);
    p
}

/// Key range holding everything strictly under `path`.
fn subtree_bounds(path: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let lo = join(path, b"");
    let mut hi = lo.clone();
    *hi.last_mut().unwrap() += 1; // '/' + 1 == '0'
    (lo, hi)
}

pub fn lstat(path: &[u8]) -> Option<OEnt> {
    let c = std::ffi::CString::new(path).ok()?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::lstat(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let kind = match st.st_mode & libc::S_IFMT {
        libc::S_IFREG => walk::KIND_FILE,
        libc::S_IFDIR => KIND_DIR,
        libc::S_IFLNK => walk::KIND_LINK,
        _ => walk::KIND_OTHER,
    };
    let hidden = if st.st_flags & libc::UF_HIDDEN != 0 { walk::FLAG_HIDDEN } else { 0 };
    Some(OEnt::new(path, kind | hidden, st.st_size as u64, st.st_mtime.clamp(0, u32::MAX as i64) as u32))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn relisted_folder_became_a_file() {
        let d = std::env::temp_dir().join(format!("fsearch-relisted-{}", std::process::id()));
        std::fs::create_dir_all(d.join("swap")).unwrap();
        std::fs::write(d.join("swap/old"), "x").unwrap();
        let d = d.canonicalize().unwrap();
        let root = d.as_os_str().as_encoded_bytes();
        let mut live = Live::new(base_for(root));
        let swap = join(root, b"swap");
        std::fs::write(d.join("swap/new"), "y").unwrap();
        live.apply_dir(&swap, false);
        std::fs::remove_dir_all(d.join("swap")).unwrap();
        std::fs::write(d.join("swap"), "abc").unwrap();
        for _ in 0..2 {
            live.apply_dir(&swap, false);
        }
        std::fs::remove_dir_all(d).unwrap();
        let saved = Index::build(live.to_listings(), 0, 0, b"");
        let id = saved.lookup_exact(&swap).unwrap() as usize;
        assert_eq!(saved.kind(id) & 3, walk::KIND_FILE);
        assert_eq!(saved.size_of(id), 3);
        assert!(live.current_children(&swap).is_empty());
        assert_eq!(live.trees, [swap]);
    }

    #[test]
    fn overlay_limits_keep_the_same_prefix() {
        use crate::query::{Query, Searcher};
        let mut live = Live::new(Index::build(vec![Listing::default()], 0, 0, b""));
        for i in (0..300).rev() {
            let path = format!("/item{i:03}").into_bytes();
            let kind = if i % 2 == 0 { KIND_DIR } else { walk::KIND_FILE };
            live.put(path.clone(), OEnt::new(&path, kind, 0, 0));
        }
        let paths = |limit| {
            let q = Query::parse(&format!("item limit:{limit}"), "/h").unwrap();
            Searcher { live: &live }.search(&q).into_iter().map(|h| h.over.unwrap()).collect::<Vec<_>>()
        };
        let all = paths(300);
        assert_eq!(all.len(), 300);
        assert_eq!(all[0], b"/item001");
        for n in [0, 1, 2, 149, 150, 151, 299] {
            assert_eq!(paths(n), all[..n], "limit {n}");
        }
    }

    /// An index of `root` with real paths: the folders above it as one-entry
    /// listings, then a scan of it.
    fn base_for(root: &[u8]) -> Index {
        let comps: Vec<&[u8]> = root.split(|&b| b == b'/').filter(|c| !c.is_empty()).collect();
        let k = comps.len() as u32;
        let above = |(i, c): (usize, &&[u8])| {
            let e = RawEnt { name_off: 0, name_len: c.len() as u16, kind: KIND_DIR, size: 0, mtime: 0, child: i as u32 + 1 };
            Listing { id: i as u32, names: c.to_vec(), ents: vec![e], failed: false }
        };
        let mut ls: Vec<Listing> = comps.iter().enumerate().map(above).collect();
        for mut l in walk::scan(root, 2) {
            l.id += k;
            for e in l.ents.iter_mut().filter(|e| e.child != NONE) {
                e.child += k;
            }
            ls.push(l);
        }
        Index::build(ls, 0, 0, b"")
    }

    /// A folder deleted (or made a file) while only its parent's event
    /// arrives: what was added inside it since the save goes too, and its
    /// content is resynced.
    #[test]
    fn folder_gone_takes_what_was_added() {
        let d = std::env::temp_dir().join(format!("fsearch-live-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        for f in ["sub/old", "swap/old"] {
            std::fs::create_dir_all(d.join(f).parent().unwrap()).unwrap();
            std::fs::write(d.join(f), "x").unwrap();
        }
        let d = d.canonicalize().unwrap();
        let root = d.as_os_str().as_encoded_bytes().to_vec();
        let mut live = Live::new(base_for(&root));
        for f in ["sub", "swap"] {
            std::fs::write(d.join(f).join("new"), "x").unwrap();
            live.apply_dir(&join(&root, f.as_bytes()), false);
        }
        std::fs::remove_dir_all(d.join("sub")).unwrap();
        std::fs::remove_dir_all(d.join("swap")).unwrap();
        std::fs::write(d.join("swap"), "x").unwrap();
        live.trees.clear();
        live.apply_dir(&root, false);
        let _ = std::fs::remove_dir_all(&d);
        let rel = |k: &Vec<u8>| String::from_utf8_lossy(&k[root.len()..]).into_owned();
        assert_eq!(live.over.keys().filter(|k| k.starts_with(&root)).map(rel).collect::<Vec<_>>(), ["/swap"]);
        live.trees.sort();
        assert_eq!(live.trees.iter().map(rel).collect::<Vec<_>>(), ["/sub", "/swap"]);
    }

    /// `foo` gone says nothing of `Foo` beside it (two names, where the
    /// volume tells case apart): neither is it or what it holds removed.
    #[test]
    fn removal_goes_by_exact_name() {
        let ent = |len, kind, child| RawEnt { name_off: 0, name_len: len, kind, size: 1, mtime: 1, child };
        let one = |id, name: &[u8], kind, child| Listing { id, names: name.to_vec(), ents: vec![ent(name.len() as u16, kind, child)], failed: false };
        let ls = || vec![one(0, b"dir", KIND_DIR, 1), one(1, b"Foo", KIND_DIR, 2), one(2, b"keep.txt", walk::KIND_FILE, NONE)];
        let found = |live: &Live, q: &str| crate::query::Searcher { live }.search(&crate::query::Query::parse(q, "/h").unwrap()).len();
        let mut live = Live::new(Index::build(ls(), 0, 0, b"/h"));
        live.remove_path(b"/dir/foo");
        assert_eq!((found(&live, "keep"), found(&live, "Foo kind:dir")), (1, 1));
        let saved = Live::new(Index::build(live.to_listings(), 0, 0, b"/h"));
        assert_eq!((found(&saved, "keep"), found(&saved, "Foo kind:dir")), (1, 1), "after a compaction");
        // Searches may still spell a folder in any case.
        assert_eq!(found(&live, "in:/DIR/foo keep"), 1);
        live.remove_path(b"/dir/Foo");
        assert_eq!((found(&live, "keep"), found(&live, "Foo kind:dir")), (0, 0));
    }

    #[test]
    fn mount_changes_replace_the_subtree() {
        let one = |name: &[u8], kind, child| Listing {
            names: name.to_vec(),
            ents: vec![RawEnt { name_off: 0, name_len: name.len() as u16, kind, size: 0, mtime: 0, child }],
            ..Listing::default()
        };
        let root = one(b"disk", KIND_DIR, 1);
        let child = Listing { id: 1, ..one(b"old", walk::KIND_FILE, NONE) };
        let mut live = Live::new(Index::build(vec![root, child], 0, 0, b""));
        let event = |kind, scans| Fetched {
            path: b"/".to_vec(),
            recursive: false,
            blocked: false,
            attrs: None,
            listing: Some(one(b"disk", kind, NONE)),
            scans,
        };
        live.apply(event(KIND_DIR | FLAG_MOUNT, HashMap::new()));
        assert!(live.base_alive(b"/disk/old").is_none());
        let scan = vec![one(b"new", walk::KIND_FILE, NONE)];
        live.apply(event(KIND_DIR, HashMap::from([(b"/disk".to_vec(), scan)])));
        assert!(live.over.contains_key(&b"/disk/new"[..]));
        live.apply(event(KIND_DIR | FLAG_MOUNT, HashMap::new()));
        assert!(!live.over.contains_key(&b"/disk/new"[..]));
    }

    #[test]
    fn recursive_fetch_keeps_hidden_flag() {
        use std::os::unix::ffi::OsStrExt;
        let path = std::env::temp_dir().join(format!("fsearch-hidden-{}", std::process::id()));
        let file = std::fs::File::create_new(&path).unwrap();
        use std::os::fd::AsRawFd;
        assert_eq!(unsafe { libc::fchflags(file.as_raw_fd(), libc::UF_HIDDEN) }, 0);
        let live = Live::new(Index::build(vec![Listing::default()], 0, 0, b""));
        let f = live.fetch(path.as_os_str().as_bytes(), true);
        std::fs::remove_file(path).unwrap();
        assert_eq!(f.attrs.unwrap().kind, walk::KIND_FILE | walk::FLAG_HIDDEN);
    }

    #[test]
    fn hidden_flag_survives_relist_and_compaction() {
        let listing = |kind| Listing {
            names: b"file".to_vec(),
            ents: vec![RawEnt { name_off: 0, name_len: 4, kind, size: 10, mtime: 1, child: NONE }],
            ..Listing::default()
        };
        for hidden in [walk::FLAG_HIDDEN, 0] {
            let before = walk::KIND_FILE | (hidden ^ walk::FLAG_HIDDEN);
            let mut live = Live::new(Index::build(vec![listing(before)], 0, 0, b""));
            live.apply(Fetched {
                path: b"/".to_vec(),
                recursive: false,
                blocked: false,
                attrs: None,
                listing: Some(listing(walk::KIND_FILE | hidden)),
                scans: HashMap::new(),
            });
            let saved = Index::build(live.to_listings(), 0, 0, b"");
            assert_eq!(saved.kind(saved.lookup(b"/file").unwrap() as usize), walk::KIND_FILE | hidden);
        }
    }

    /// A recursive event on a mount point (/dev here) doesn't crawl the
    /// mounted volume: it is an entry flagged as a scan flags it.
    #[test]
    fn mount_point_not_crawled() {
        let live = Live::new(Index::build(vec![Listing::default()], 0, 0, b""));
        let f = live.fetch(b"/dev", true);
        assert!(f.scans.is_empty() && f.attrs.is_some_and(|a| a.kind & FLAG_MOUNT != 0));
        assert!(!walk::is_mount(b"/usr/bin") && !walk::is_mount(b"/Users") && walk::is_mount(b"/System/Volumes/Data"));
    }

    /// A directory that cannot be listed still has its indexed children.
    /// A directory that can be listed and is empty does not.
    #[test]
    fn unreadable_directory_keeps_its_children() {
        let d = std::env::temp_dir().join(format!("fsearch-live-unreadable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let sub = d.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("file"), "x").unwrap();
        let d = d.canonicalize().unwrap();
        let root = d.as_os_str().as_encoded_bytes().to_vec();
        let sub_path = join(&root, b"sub");
        let file = join(&sub_path, b"file");
        let mut live = Live::new(base_for(&root));
        let alive = |live: &Live, p: &[u8]| live.base.lookup(p).is_some_and(|e| !live.is_dead(e)) || live.over.contains_key(p);
        assert!(alive(&live, &file));
        let mut perms = std::fs::metadata(d.join("sub")).unwrap().permissions();
        perms.set_mode(0o0);
        std::fs::set_permissions(d.join("sub"), perms.clone()).unwrap();
        live.apply_dir(&sub_path, true);
        perms.set_mode(0o755);
        std::fs::set_permissions(d.join("sub"), perms).unwrap();
        assert!(alive(&live, &file), "open failure dropped indexed children");
        std::fs::remove_file(d.join("sub").join("file")).unwrap();
        live.apply_dir(&sub_path, true);
        let _ = std::fs::remove_dir_all(&d);
        assert!(!alive(&live, &file), "a listed empty directory keeps deleted children");
    }

    /// A recursive update of the parent, whose child directory cannot be listed,
    /// keeps that child's indexed files. Listing the parent afterwards drops a file that is gone.
    #[test]
    fn unreadable_nested_directory_keeps_its_children() {
        let d = std::env::temp_dir().join(format!("fsearch-live-nested-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let sub = d.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("file"), "x").unwrap();
        let d = d.canonicalize().unwrap();
        let root = d.as_os_str().as_encoded_bytes().to_vec();
        let file = join(&join(&root, b"sub"), b"file");
        let mut live = Live::new(base_for(&root));
        let alive = |live: &Live, p: &[u8]| live.base.lookup(p).is_some_and(|e| !live.is_dead(e)) || live.over.contains_key(p);
        assert!(alive(&live, &file));
        let mut perms = std::fs::metadata(d.join("sub")).unwrap().permissions();
        perms.set_mode(0o0);
        std::fs::set_permissions(d.join("sub"), perms.clone()).unwrap();
        live.apply_dir(&root, true);
        perms.set_mode(0o755);
        std::fs::set_permissions(d.join("sub"), perms).unwrap();
        assert!(alive(&live, &file), "a nested open failure dropped indexed children");
        std::fs::remove_file(d.join("sub").join("file")).unwrap();
        live.apply_dir(&root, true);
        let _ = std::fs::remove_dir_all(&d);
        assert!(!alive(&live, &file), "a listed directory keeps a deleted child");
    }
}
