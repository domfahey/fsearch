//! The daemon: one `Engine`, answering JSON lines over a unix socket.
//! `fsearch stdio`, `fsearch mcp` and the CLI are thin clients.

use crate::frecency::{self, Frecency};
use crate::git::{self, Git};
use fsearch::walk::{KIND_DIR, KIND_FILE, KIND_LINK, KIND_OTHER};
use fsearch::{Engine, Found, GrepMode, Options, Query};
use regex::bytes::Regex;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn socket_path(dir: &Path) -> PathBuf {
    dir.join("fsearch.sock")
}

pub fn serve(dir: PathBuf, home: String) {
    // One daemon per socket. (The engine's own lock decides who writes the
    // index: an app embedding fsearch may own it while the daemon follows.)
    std::fs::create_dir_all(&dir).ok();
    // Opened without truncating: a loser must not wipe the owner's pid.
    let Ok(mut lock) = std::fs::OpenOptions::new().write(true).create(true).truncate(false).open(dir.join("socket.lock")) else { return };
    if !try_lock(&lock) {
        eprintln!("{} another fsearch daemon is running", fsearch::query::now_secs());
        return;
    }
    // The pid lets `stop` find us.
    let _ = lock.set_len(0).and_then(|_| write!(lock, "{}", std::process::id()));
    let git = Git::new(&home);
    git::kill_on_term();
    let engine = match Engine::start(Options { dir: dir.clone(), home, skip: None }) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("{} {e}", fsearch::query::now_secs());
            return;
        }
    };
    let g = git.clone();
    engine.on_change(move |dirs| g.changed(dirs));
    let cx = Arc::new(Ctx { engine, git, frecency: Frecency::load(dir.join("frecency")) });
    let sock = socket_path(&dir);
    let _ = std::fs::remove_file(&sock);
    let listener = match UnixListener::bind(&sock) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("{} {}: {e}", fsearch::query::now_secs(), sock.display());
            return;
        }
    };
    accept(&listener, MAX_CONNS, move |conn| handle(conn, &cx));
}

/// Connections served at once: each holds a thread, and a session (an
/// editor, an agent) keeps its own open.
const MAX_CONNS: usize = 256;
/// The longest request line.
const MAX_LINE: usize = 1 << 20;

/// Hand each connection to `serve` on a thread of its own, at most `max` at
/// a time: one more is told so and closed.
fn accept(listener: &UnixListener, max: usize, serve: impl Fn(UnixStream) + Clone + Send + 'static) {
    // Held by each connection's thread, until it ends however it does.
    let open = Arc::new(());
    for mut conn in listener.incoming().flatten() {
        if Arc::strong_count(&open) > max {
            let _ = conn.write_all(b"{\"error\":\"too many connections\",\"ok\":false}\n");
            continue;
        }
        let (serve, held) = (serve.clone(), open.clone());
        // (No thread to be had: the connection closes.)
        let _ = std::thread::Builder::new().spawn(move || {
            let _held = held;
            serve(conn)
        });
    }
}

/// The next request line, empty at the end of them; an error once it is
/// longer than MAX_LINE.
fn read_request(r: &mut impl BufRead) -> std::io::Result<String> {
    let mut line = Vec::new();
    std::io::Read::take(&mut *r, MAX_LINE as u64 + 1).read_until(b'\n', &mut line)?;
    if line.len() > MAX_LINE {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("request longer than {MAX_LINE} bytes")));
    }
    String::from_utf8(line).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// What requests reach: the engine, the git status of what it finds, and
/// what you opened lately.
struct Ctx {
    engine: Engine,
    git: Arc<Git>,
    frecency: Arc<Frecency>,
}

fn try_lock(f: &std::fs::File) -> bool {
    unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(f), libc::LOCK_EX | libc::LOCK_NB) == 0 }
}

/// Stop the daemon serving `dir`, if one is running, and wait until it has
/// let go of the socket lock. One already on its way out (say, after a
/// launchd bootout) is just waited for.
pub fn stop(dir: &Path) -> Result<(), String> {
    let path = dir.join("socket.lock");
    let lock = match std::fs::File::open(&path) {
        Ok(lock) => lock,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut killed = None;
    for _ in 0..300 {
        if try_lock(&lock) {
            return Ok(());
        }
        if killed.is_none() {
            killed = std::fs::read_to_string(&path).ok().and_then(|s| s.trim().parse::<i32>().ok()).filter(|&p| p > 1);
            if let Some(pid) = killed {
                unsafe { libc::kill(pid, libc::SIGTERM) };
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(match killed {
        Some(pid) => format!("daemon {pid} did not exit"),
        None => "a daemon is running but did not record its pid; stop it by hand".into(),
    })
}

/// How long the cores stay clocked up after an answer to a client that is
/// still connected (typing): most gaps between keystrokes are shorter.
const WARM: Duration = Duration::from_millis(250);

fn handle(mut conn: UnixStream, cx: &Ctx) {
    // Content searches run on this thread: keep them on performance cores.
    unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0) };
    let Ok(r) = conn.try_clone() else { return };
    let (mut r, mut out) = (BufReader::new(r), Vec::new());
    loop {
        let line = match read_request(&mut r) {
            Ok(line) if line.is_empty() => return,
            Ok(line) => line,
            Err(e) => {
                out.clear();
                put(&mut out, &json!({"ok": false, "error": e.to_string()}));
                let _ = conn.write_all(&out);
                return;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        out.clear();
        respond(&line, cx, &mut out);
        if conn.write_all(&out).is_err() {
            return;
        }
        if waiting(&conn) {
            cx.engine.keep_warm(WARM);
        }
    }
}

/// The client is still connected with nothing more to ask yet: a session
/// whose next request is a keystroke away. (One-shot clients like the CLI
/// close their side as soon as the request is out.)
fn waiting(conn: &UnixStream) -> bool {
    let mut b = 0u8;
    let n = unsafe { libc::recv(std::os::fd::AsRawFd::as_raw_fd(conn), (&raw mut b).cast(), 1, libc::MSG_PEEK | libc::MSG_DONTWAIT) };
    n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::WouldBlock
}

/// The answer to one request line, as one line of JSON.
fn respond(line: &str, cx: &Ctx, out: &mut Vec<u8>) {
    let v: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return put(out, &json!({"ok": false, "error": format!("bad json: {e}")})),
    };
    let id = v.get("id").unwrap_or(&Value::Null);
    match run(&v, cx) {
        Ok(Reply::Hits(found, took_us, next, annotate)) => {
            let hits = found
                .iter()
                .map(|f| Hit {
                    git: annotate.then(|| cx.git.status(f.path.as_os_str().as_bytes()).and_then(git::word)).flatten(),
                    kind: kind_name(f.kind),
                    mtime: f.mtime,
                    path: f.path.to_string_lossy(),
                    score: f.score,
                    size: f.size,
                })
                .collect();
            put(out, &Hits { hits, id, next, ok: true, took_us })
        }
        Ok(Reply::Value(mut r)) => {
            r["id"] = id.clone();
            put(out, &r)
        }
        Err(e) => put(out, &json!({"ok": false, "error": e, "id": id})),
    }
}

fn put(out: &mut Vec<u8>, v: &impl serde::Serialize) {
    serde_json::to_writer(&mut *out, v).expect("json");
    out.push(b'\n');
}

enum Reply {
    Value(Value),
    /// Name-search results, the search's own time (µs), for a paged request
    /// where the next page starts, and whether to give each hit's git
    /// status: the hot path, written straight from the results.
    Hits(Vec<Found>, u64, Option<usize>, bool),
}

/// The JSON of a name-search answer. Keys in sorted order, the order every
/// other answer (a `Value` object) prints in.
#[derive(serde::Serialize)]
struct Hits<'a> {
    hits: Vec<Hit<'a>>,
    id: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<usize>,
    ok: bool,
    took_us: u64,
}

#[derive(serde::Serialize)]
struct Hit<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    git: Option<&'static str>,
    kind: &'static str,
    mtime: u32,
    path: std::borrow::Cow<'a, str>,
    score: i32,
    size: u64,
}

fn run(v: &Value, cx: &Ctx) -> Result<Reply, String> {
    let engine = &cx.engine;
    let op = v.get("op").and_then(Value::as_str).unwrap_or("search");
    let is_grep = is_content_query(op, v);
    match op {
        "ping" => Ok(Reply::Value(json!({"ok": true}))),
        "save" => {
            engine.save();
            Ok(Reply::Value(json!({"ok": true, "scheduled": true})))
        }
        _ if is_grep => grep(v, cx).map(Reply::Value),
        "open" => {
            // An editor or agent opened these: they rank higher for a while.
            let paths: Vec<&str> = match (v.get("path"), v.get("paths")) {
                (Some(Value::String(p)), _) => vec![p],
                (_, Some(Value::Array(a))) => a.iter().filter_map(Value::as_str).collect(),
                _ => return Err("open needs a path (or paths)".into()),
            };
            let now = fsearch::query::now_secs();
            let home = engine.home();
            let cwd = v.get("cwd").and_then(Value::as_str).map(|c| resolve(c, home, None));
            let scores: Vec<f32> = paths.iter().map(|p| cx.frecency.open(&resolve(p, home, cwd.as_deref()), now)).collect();
            Ok(Reply::Value(json!({"ok": true, "scores": scores})))
        }
        "recent" => {
            // What you worked on lately (under `in:`, passing the query),
            // best first: opens and your commits (see `frecent`).
            let (mut q, sels) = parse_request(v, engine.home())?;
            let x = Extras::parse(v, &mut q, sels, false, false, engine.home())?;
            x.ready(cx, &q)?;
            let top = frecent(cx, q.scope.as_deref(), fsearch::query::now_secs());
            let hits =
                top.into_iter().filter(|(p, _)| x.keep(&cx.git, p)).filter_map(|(p, s)| Some(Found { score: (s * 100.0) as i32, ..found(&q, &p)? }));
            Ok(Reply::Hits(hits.take(q.limit).collect(), 0, None, x.annotate))
        }
        "git" => {
            // The repo holding a folder, its status read in the background
            // (`fsearch mcp` asks at start, so the first search has it).
            let p = v.get("path").and_then(Value::as_str).ok_or("git needs a path")?;
            let home = engine.home();
            let cwd = v.get("cwd").and_then(Value::as_str).map(|c| resolve(c, home, None));
            let r = cx.git.load(&[&resolve(p, home, cwd.as_deref())[..], b"/."].concat());
            let snap = r.as_ref().and_then(|r| r.snap(Duration::ZERO));
            Ok(Reply::Value(json!({
                "ok": true,
                "root": r.as_ref().map(|r| String::from_utf8_lossy(&r.root).into_owned()),
                "read": snap.is_some(),
                "changed": snap.map(|s| s.files.values().chain(s.dirs.values()).filter(|&&b| b & git::IGNORED == 0).count()),
            })))
        }
        "status" => {
            let s = engine.status();
            if !s.ready {
                return Err(engine.indexing());
            }
            let mut v = serde_json::to_value(s).map_err(|e| e.to_string())?;
            v["ok"] = true.into();
            Ok(Reply::Value(v))
        }
        "search" | "glob" => {
            let (mut q, sels) = parse_request(v, engine.home())?;
            let x = Extras::parse(v, &mut q, sels, op == "glob", false, engine.home())?;
            let t = Instant::now();
            if x.plain() {
                let found = engine.search(&q)?;
                return Ok(Reply::Hits(found, t.elapsed().as_micros() as u64, None, false));
            }
            x.ready(cx, &q)?;
            let path = |f: &Found| f.path.as_os_str().as_bytes().to_vec();
            // Boosts reorder a fixed window, whatever the page.
            let reranks = x.boost || x.near.is_some();
            let (limit, want) = (q.limit, if reranks { x.offset.saturating_add(q.limit).max(RERANK) } else { x.offset.saturating_add(q.limit) });
            let (mut found, cut) = if x.listed() {
                let mut all = from_git(cx, &q, &x, want.saturating_add(1));
                all.retain(|f| x.keep(&cx.git, &path(f)));
                (all, false)
            } else {
                fetch_kept(
                    &x,
                    want,
                    MAX_FETCH,
                    |f| x.keep(&cx.git, &path(f)),
                    |n| {
                        q.limit = n;
                        Ok((engine.search(&q)?, false))
                    },
                )?
            };
            if reranks {
                rerank(cx, &mut found, x.boost, x.near.as_deref());
            }
            let next = page_next(x.cut(&mut found, limit), cut, x.offset, found.len());
            Ok(Reply::Hits(found, t.elapsed().as_micros() as u64, next, x.annotate))
        }
        _ => Err(format!("unknown op {op}")),
    }
}

/// What a request may add to the query language: a page offset (`offset`;
/// answers then say where the next page starts); globs a path must
/// (`src/**/*.rs`) or must not (`!test/`) match, relative to the `in:`
/// folder, else `cwd`, else `/`; `git:` filters in `q` (`git:modified`,
/// `!git:ignored`; without `in:`, within `cwd`); each hit's git status
/// (`"git": true`); and leaving out what git ignores where its status is
/// known (`"ignored": false`); and, for a name search, reordering the best
/// hits by frecency (`"boost": true`) and nearness to the file you're in
/// (`"near": path`), see `rerank`. The `glob` op lists what its `pattern`
/// matches.
#[derive(Default)]
struct Extras {
    offset: usize,
    paged: bool,
    /// Checked on each hit: the negative globs, and positive ones past the
    /// first (which the query applies itself, as its `path:` regex).
    globs: Vec<(Regex, bool)>,
    /// `git:` filters, true if negated.
    sels: Vec<(git::Sel, bool)>,
    annotate: bool,
    hide_ignored: bool,
    cwd: Option<Vec<u8>>,
    boost: bool,
    near: Option<Vec<u8>>,
}

/// Request fields `Extras` reads, not query filters.
const EXTRAS: &[&str] = &["offset", "cursor", "glob", "cwd", "git", "ignored", "boost", "near"];
/// Frecency reorders this many of the best hits (a fixed window, so pages
/// agree). Replays did as well with 32-200: a file needs to be among them.
const RERANK: usize = 256;

/// How long a `git:` filter waits for a repo's first `git status`.
const GIT_WAIT: Duration = Duration::from_secs(5);
/// The most repos below its folder a `git:` filter reads...
const MAX_REPOS: usize = 16;
/// ...and folders git lists whole (untracked, ignored) it searches.
const MAX_DIRS: usize = 64;

impl Extras {
    fn parse(v: &Value, q: &mut Query, sels: Vec<(git::Sel, bool)>, glob_op: bool, grep: bool, home: &str) -> Result<Extras, String> {
        let cwd = v.get("cwd").and_then(Value::as_str).map(|c| resolve(c, home, None));
        let near = v.get("near").and_then(Value::as_str).map(|p| resolve(p, home, cwd.as_deref()));
        // `cursor` too, except in a grep: there it is where the content
        // index's ranking resumes (see `grep`), not a count of files shown.
        let at = v.get("offset").or(v.get("cursor").filter(|_| !grep));
        let mut x = Extras {
            offset: 0,
            paged: glob_op || at.is_some(),
            globs: Vec::new(),
            annotate: v.get("git") == Some(&Value::Bool(true)),
            hide_ignored: v.get("ignored") == Some(&Value::Bool(false)) && !sels.contains(&(git::Sel::Ignored, false)),
            sels,
            cwd,
            boost: v.get("boost") == Some(&Value::Bool(true)),
            near,
        };
        if let Some(o) = at {
            // Past the last offset every page is empty (see `cut`).
            x.offset = (o.as_u64().or_else(|| o.as_str()?.parse().ok()).ok_or("offset must be a number")?).min(MAX_FETCH as u64 + 1) as usize;
        }
        let mut globs: Vec<&str> = match v.get("glob") {
            None => Vec::new(),
            Some(Value::String(g)) => vec![g],
            Some(Value::Array(a)) => a.iter().map(|g| g.as_str().ok_or("glob must be a string or a list of them")).collect::<Result<_, _>>()?,
            Some(_) => return Err("glob must be a string or a list of them".into()),
        };
        if glob_op {
            globs.insert(0, v.get("pattern").and_then(Value::as_str).ok_or("glob needs a pattern")?);
            q.kind = q.kind.or(Some(KIND_FILE));
        }
        // `git:` filters are about one repo: without `in:`, the one holding `cwd`.
        if !x.sels.is_empty()
            && q.scope.is_none()
            && let Some(c) = &x.cwd
        {
            q.scope = Some(git_root(c).unwrap_or_else(|| c.clone()));
        }
        let base = q.scope.clone().or(x.cwd.clone()).unwrap_or_default();
        for g in globs {
            let (neg, g) = g.strip_prefix('!').map_or((false, g), |g| (true, g));
            let re = glob_regex(g, &base)?;
            if neg || q.path_re.is_some() {
                x.globs.push((re, neg));
                continue;
            }
            // The first positive glob narrows the search itself: to the
            // folder its leading literal part names, to its extensions,
            // and as the query's path regex.
            if let Some(dir) = glob_dir(g, &base)
                && q.scope.as_ref().is_none_or(|s| within(&dir, s))
            {
                q.scope = Some(dir);
            }
            if q.exts.is_empty() {
                q.exts = folded_glob_exts(g);
            }
            q.path_re = Some(re);
        }
        Ok(x)
    }

    /// Nothing beyond the query language: answered exactly as before.
    fn plain(&self) -> bool {
        !self.paged && self.globs.is_empty() && self.sels.is_empty() && !self.annotate && !self.hide_ignored && !self.boost && self.near.is_none()
    }

    /// A positive `git:` filter for statuses git lists (modified...): its
    /// hits come from the repos' status, not a search.
    fn listed(&self) -> bool {
        self.sels.iter().any(|&(s, neg)| !neg && s.listed())
    }

    /// The folder the git parts are about: the scope, else `cwd`.
    fn base<'a>(&'a self, q: &'a Query) -> Option<&'a [u8]> {
        q.scope.as_deref().or(self.cwd.as_deref())
    }

    /// Have the status of the repo in question read: waited for by `git:`
    /// filters (an error if it takes too long), started for the rest.
    fn ready(&self, cx: &Ctx, q: &Query) -> Result<(), String> {
        let Some(base) = self.base(q).filter(|_| !self.sels.is_empty() || self.annotate || self.hide_ignored || self.boost) else { return Ok(()) };
        if self.sels.is_empty() {
            cx.git.load(&[base, b"/."].concat());
            return Ok(());
        }
        // A `git:` filter is about the repo holding the folder and those below it.
        let deadline = Instant::now() + GIT_WAIT;
        for r in repos_at(cx, Some(base)) {
            if r.snap(deadline.saturating_duration_since(Instant::now())).is_none() {
                return Err(format!("still reading the git status of {}: try again in a few seconds", String::from_utf8_lossy(&r.root)));
            }
        }
        Ok(())
    }

    fn keep(&self, git: &Git, path: &[u8]) -> bool {
        if !self.globs.iter().all(|(re, neg)| re.is_match(path) != *neg) {
            return false;
        }
        if self.sels.is_empty() && !self.hide_ignored {
            return true;
        }
        let s = git.status(path);
        self.sels.iter().all(|&(sel, neg)| sel.test(s) != neg) && !(self.hide_ignored && s.is_some_and(|s| s & git::IGNORED != 0))
    }

    /// Cut `v` (every result so far, best first) to the page at the
    /// offset (past MAX_FETCH, an empty one); where the next page starts, if
    /// one does (`page_next` has the last word).
    fn cut<T>(&self, v: &mut Vec<T>, limit: usize) -> Option<usize> {
        if self.offset > MAX_FETCH {
            v.clear();
            return None;
        }
        let want = self.offset.saturating_add(limit);
        let more = v.len() > want;
        v.truncate(want);
        v.drain(..self.offset.min(v.len()));
        more.then_some(self.offset + v.len())
    }
}

/// The hits of a query with a positive `git:` filter for listed statuses:
/// the files that status lists in the repos at or under the scope (else
/// `cwd`; else every repo searched so far), as the rest of the query
/// matches them, best first. A folder git lists whole (untracked, ignored)
/// is searched within the scope, at most MAX_DIRS of them, and at most
/// `want` hits from each.
fn from_git(cx: &Ctx, q: &Query, x: &Extras, want: usize) -> Vec<Found> {
    let deadline = Instant::now() + GIT_WAIT;
    let pass = |bits: u8| x.sels.iter().filter(|(s, neg)| !neg && s.listed()).all(|(s, _)| s.test(Some(bits)));
    let (mut out, mut dirs) = (Vec::new(), Vec::new());
    for r in repos_at(cx, x.base(q)) {
        let Some(snap) = r.snap(deadline.saturating_duration_since(Instant::now())) else { continue };
        for (rel, bits) in snap.files.iter().chain(&snap.dirs).filter(|(_, b)| pass(**b)) {
            let path = [&r.root[..], b"/", rel].concat();
            if let Some(f) = found_git(q, &path, *bits) {
                out.push(f);
            }
            if snap.dirs.contains_key(rel) {
                dirs.push(path);
            }
        }
    }
    dirs.sort();
    // Within the scope: the folder, or the scope itself if it's inside one.
    let inside = dirs.into_iter().filter_map(|d| match &q.scope {
        Some(s) if !within(&d, s) => within(s, &d).then(|| s.clone()),
        _ => Some(d),
    });
    for d in inside.take(MAX_DIRS) {
        let mut sub = q.clone();
        (sub.scope, sub.limit) = (Some(d), want);
        out.extend(cx.engine.search(&sub).unwrap_or_default());
    }
    out.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.path.cmp(&b.path)));
    out.dedup_by(|a, b| a.path == b.path);
    out
}

/// The repos a `git:` filter is about: the one holding `base` and those
/// below it (by their `.git` in the index, at most MAX_REPOS), their status
/// read if it isn't yet; without `base`, every repo searched so far.
fn repos_at(cx: &Ctx, base: Option<&[u8]>) -> Vec<Arc<git::Repo>> {
    let Some(base) = base else { return cx.git.known_under(b"/") };
    let mut repos: Vec<Arc<git::Repo>> = cx.git.load(&[base, b"/."].concat()).into_iter().collect();
    let mut dq = Query::parse("", cx.engine.home()).unwrap_or_default();
    (dq.name_re, dq.scope, dq.limit) = (Regex::new(r"^\.git$").ok(), Some(base.to_vec()), MAX_REPOS);
    for f in cx.engine.search(&dq).unwrap_or_default() {
        if let Some(r) = cx.git.load(f.path.as_os_str().as_bytes())
            && !repos.iter().any(|o| Arc::ptr_eq(o, &r))
        {
            repos.push(r);
        }
    }
    repos
}

/// Is `path` `dir` or inside it (by whole folder names: /p/abc isn't in /p/a)?
fn within(path: &[u8], dir: &[u8]) -> bool {
    path.starts_with(dir) && (path.len() == dir.len() || dir.ends_with(b"/") || path[dir.len()] == b'/')
}

/// A path as a hit, if it exists and the query matches it.
fn found(q: &Query, path: &[u8]) -> Option<Found> {
    found_git(q, path, 0)
}

/// Only a missing deletion can stand in for a zero-sized file.
fn found_git(q: &Query, path: &[u8], bits: u8) -> Option<Found> {
    use std::io::ErrorKind;
    use std::os::unix::fs::MetadataExt;
    let m = match std::fs::symlink_metadata(std::ffi::OsStr::from_bytes(path)) {
        Ok(m) => m,
        Err(e) if bits & git::DELETED != 0 && matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            let score = q.match_path(path, KIND_FILE, 0, 0)?;
            return Some(Found { path: PathBuf::from(std::ffi::OsStr::from_bytes(path)), kind: KIND_FILE, size: 0, mtime: 0, score });
        }
        Err(_) => return None,
    };
    let t = m.file_type();
    let kind = if t.is_dir() {
        KIND_DIR
    } else if t.is_symlink() {
        KIND_LINK
    } else if t.is_file() {
        KIND_FILE
    } else {
        KIND_OTHER
    };
    let (size, mtime) = (m.size(), m.mtime().clamp(0, u32::MAX as i64) as u32);
    let score = q.match_path(path, kind, size, mtime)?;
    Some(Found { path: PathBuf::from(std::ffi::OsStr::from_bytes(path)), kind, size, mtime, score })
}

/// The top folder of the repo holding `dir`, if any.
fn git_root(dir: &[u8]) -> Option<Vec<u8>> {
    let mut d = dir;
    loop {
        if std::fs::symlink_metadata(std::ffi::OsStr::from_bytes(&[d, b"/.git"].concat())).is_ok() {
            return Some(d.to_vec());
        }
        d = &d[..d.iter().rposition(|&b| b == b'/').filter(|&i| i > 0)?];
    }
}

/// Where the next page starts. An empty page does not repeat the cursor, and
/// none starts past MAX_FETCH.
fn page_next(explicit: Option<usize>, early: bool, offset: usize, shown: usize) -> Option<usize> {
    explicit.or(early.then_some(offset + shown)).filter(|&n| shown > 0 && n > offset && n <= MAX_FETCH)
}

/// `op: grep`, a content field, or a content token. A `path:` value that
/// merely contains one of those words is still a name search.
fn is_content_query(op: &str, v: &Value) -> bool {
    if op == "grep" {
        return true;
    }
    if op != "search" {
        return false;
    }
    let field = |k: &str| v.get(k).and_then(Value::as_str).is_some_and(|s| !s.is_empty());
    if ["grep", "regex", "content", "symbol", "sym"].iter().any(|k| field(k)) {
        return true;
    }
    let q = v.get("q").and_then(Value::as_str).unwrap_or("");
    fsearch::query::split_words(q).iter().any(|t| ["grep:", "regex:", "sym:", "content:", "symbol:"].iter().any(|k| t.starts_with(k)))
}

/// `~` and `~/` expand to `home`. A relative path joins `cwd` when the request has one, else `home`.
fn resolve(p: &str, home: &str, cwd: Option<&[u8]>) -> Vec<u8> {
    let expanded = fsearch::query::expand_home(p, home);
    let full = if expanded.starts_with('/') {
        expanded
    } else {
        let base = match cwd {
            Some(c) if !c.is_empty() => String::from_utf8_lossy(c).into_owned(),
            _ => {
                let h = home.trim_end_matches('/');
                if h.is_empty() { "/".to_string() } else { h.to_string() }
            }
        };
        let base = base.trim_end_matches('/');
        if base.is_empty() || base == "/" { format!("/{expanded}") } else { format!("{base}/{expanded}") }
    };
    std::fs::canonicalize(&full).map_or_else(|_| full.into_bytes(), |c| c.as_os_str().as_bytes().to_vec())
}

/// The most hits a search looks through for a page that passes its globs,
/// and the last offset a page can start at.
pub const MAX_FETCH: usize = 20_000;
/// The most files a grep looks through for a page that passes its globs.
const MAX_GREP: usize = 2_000;
/// The most matching lines a grep gives per file, and lines around each.
const MAX_PER_FILE: usize = 10_000;
const MAX_CONTEXT: usize = 1_000;
/// About the most an answer's lines hold, over all its files: the two above
/// alone allow gigabytes, each line around many matches given with each.
const MAX_BYTES: usize = 16 << 20;

/// Results passing `keep`, best first, more than `want` of them unless
/// the search runs dry, stops early (out of time: then true) or reaches
/// `cap`. `search(n)` gives the best `n` (and whether it stopped early);
/// it's asked for more and more until enough pass. One that stopped before it
/// got as far as the one before doesn't lose what that one found.
fn fetch_kept<T>(
    x: &Extras,
    want: usize,
    cap: usize,
    keep: impl Fn(&T) -> bool,
    mut search: impl FnMut(usize) -> Result<(Vec<T>, bool), String>,
) -> Result<(Vec<T>, bool), String> {
    // Room for some to fail the filters (not for ignored files: few name
    // or content hits are); more if too many do.
    let mut fetch = if x.globs.is_empty() && x.sels.is_empty() { want.saturating_add(1) } else { want.saturating_mul(2).saturating_add(16) };
    let mut before = Vec::new();
    loop {
        let n = fetch.min(cap);
        let (mut got, cut) = search(n)?;
        let full = got.len() == n;
        got.retain(&keep);
        if cut && got.len() < before.len() {
            return Ok((before, cut));
        }
        if got.len() > want || !full || n == cap || cut {
            return Ok((got, cut));
        }
        before = got;
        fetch = fetch.saturating_mul(8);
    }
}

/// The files under `dir` (None: anywhere) you worked on lately, most
/// first, with their frecency: opens, and your commits in the repo holding
/// `dir`. (Recent mtimes count for hits, but listing them takes a scan.)
fn frecent(cx: &Ctx, dir: Option<&[u8]>, now: u32) -> Vec<(Vec<u8>, f32)> {
    let mut m: std::collections::HashMap<Vec<u8>, f32> = std::collections::HashMap::new();
    let commits = dir.map(|d| cx.git.history_under(d, now)).unwrap_or_default();
    for (p, s) in cx.frecency.under(dir.unwrap_or(b"/"), now).into_iter().chain(commits) {
        *m.entry(p).or_default() += s;
    }
    let mut v: Vec<(Vec<u8>, f32)> = m.into_iter().collect();
    v.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    v
}

/// Reorder the best RERANK of `hits` (all kept so far, best first) by
/// score plus frecency (`boost`: opens, your commits, and the file's mtime
/// as one more open, see `frecency::boost`) and nearness to the `near` file
/// (`nearness`). What it can't do: lift a file the query ranks below them
/// (the ranking in `query.rs` knows nothing of either).
fn rerank(cx: &Ctx, hits: &mut [Found], boost: bool, near: Option<&[u8]>) {
    let now = fsearch::query::now_secs();
    let n = hits.len().min(RERANK);
    for f in &mut hits[..n] {
        let p = f.path.as_os_str().as_bytes();
        if boost {
            f.score += frecency::boost(cx.frecency.score(p, now) + cx.git.history(p, now) + frecency::decay(now.saturating_sub(f.mtime)));
        }
        if let Some(near) = near {
            f.score += nearness(near, p);
        }
    }
    // Stable: equals keep their order.
    hits[..n].sort_by_key(|f| std::cmp::Reverse(f.score));
}

/// How near `path` is to `near` (the file you're in): +12 in its folder,
/// 3 less per folder between them; the file itself -20 (it isn't what you
/// are looking for). Replaying Linux history (`near`: another file of the
/// commit), the file searched for ranks first for its name 84% -> 89%
/// on top of frecency, and an unrelated `near` costs nothing measurable.
fn nearness(near: &[u8], path: &[u8]) -> i32 {
    if path == near {
        return -20;
    }
    fn dirs(p: &[u8]) -> std::slice::Split<'_, u8, impl FnMut(&u8) -> bool> {
        p[..p.iter().rposition(|&b| b == b'/').unwrap_or(0)].split(|&b| b == b'/')
    }
    let common = dirs(near).zip(dirs(path)).take_while(|(x, y)| x == y).count();
    (12 - 3 * (dirs(near).count() + dirs(path).count() - 2 * common) as i32).max(0)
}

/// A glob as a case-insensitive regex over whole paths, relative to `base`
/// (empty: `/`). With a `/` in it, it is anchored there (`src/**/*.rs`;
/// `/etc/*.conf`); without one, it matches a name at any depth below
/// (`*.rs`); a trailing `/` matches a folder at any depth below and all
/// that's in it (`tests/`). `**` spans folders, `*` and `?` stay within one,
/// `[...]` and `{a,b}` as in a shell.
fn glob_regex(glob: &str, base: &[u8]) -> Result<Regex, String> {
    let base = base.strip_suffix(b"/").unwrap_or(base);
    let g = glob.strip_prefix("./").unwrap_or(glob);
    let (body, dir) = g.strip_suffix('/').map_or((g, false), |b| (b, true));
    let mut re = String::from("(?is)^");
    if let Some((at, rest)) = glob_split(g, base) {
        re += &regex::escape(&String::from_utf8_lossy(&at));
        re.push('/');
        translate(rest, &mut re)?;
    } else if let Some(abs) = body.strip_prefix('/') {
        re.push('/');
        translate(abs, &mut re)?;
    } else {
        re += &regex::escape(&String::from_utf8_lossy(base));
        re += "/(?:.*/)?";
        translate(body, &mut re)?;
    }
    re += if dir { "(?:/|$)" } else { "$" };
    Regex::new(&re).map_err(|e| format!("bad glob {glob}: {e}"))
}

fn translate(g: &str, re: &mut String) -> Result<(), String> {
    let mut cs = g.chars().peekable();
    let mut braces = 0;
    while let Some(c) = cs.next() {
        match c {
            '*' if cs.peek() == Some(&'*') => {
                cs.next();
                if cs.peek() == Some(&'/') {
                    cs.next();
                    *re += "(?:.*/)?";
                } else {
                    *re += ".*";
                }
            }
            '*' => *re += "[^/]*",
            '?' => *re += "[^/]",
            '[' => {
                *re += "[[";
                if cs.peek().is_some_and(|&c| c == '!' || c == '^') {
                    cs.next();
                    re.push('^');
                }
                let mut first = true;
                loop {
                    match cs.next() {
                        None => return Err(format!("unclosed [ in glob {g}")),
                        Some(']') if !first => break,
                        Some(c @ ('[' | ']' | '\\' | '&' | '~' | '-')) if c != '-' || first => {
                            re.push('\\');
                            re.push(c);
                        }
                        Some(c) => re.push(c),
                    }
                    first = false;
                }
                *re += "]&&[^/]]";
            }
            '{' => {
                braces += 1;
                *re += "(?:";
            }
            '}' if braces > 0 => {
                braces -= 1;
                re.push(')');
            }
            ',' if braces > 0 => re.push('|'),
            '\\' => *re += &regex::escape(&cs.next().map_or(String::new(), String::from)),
            c => *re += &regex::escape(c.encode_utf8(&mut [0; 4])),
        }
    }
    if braces > 0 { Err(format!("unclosed {{ in glob {g}")) } else { Ok(()) }
}

/// The folder an anchored glob's leading literal part names, as a real path
/// (`src/ui/**/*.rs` in /p: /p/src/ui): nothing it matches is outside it.
fn glob_dir(g: &str, base: &[u8]) -> Option<Vec<u8>> {
    glob_split(g, base).map(|(dir, _)| dir).filter(|d| !d.is_empty())
}

/// An anchored glob as that folder (empty: `/`) and the rest of the glob,
/// below it.
fn glob_split<'a>(g: &'a str, base: &[u8]) -> Option<(Vec<u8>, &'a str)> {
    let g = g.strip_prefix("./").unwrap_or(g);
    if g.ends_with('/') || !g.contains('/') {
        return None;
    }
    let (abs, body) = g.strip_prefix('/').map_or((false, g), |b| (true, b));
    let parts: Vec<&str> = body.split('/').collect();
    let lit: Vec<&str> = parts[..parts.len() - 1].iter().take_while(|p| !p.contains(['*', '?', '[', '{', '\\'])).copied().collect();
    let rest = &body[lit.iter().map(|p| p.len() + 1).sum()..];
    let mut dir = if abs { Vec::new() } else { base.strip_suffix(b"/").unwrap_or(base).to_vec() };
    for p in lit {
        dir.push(b'/');
        dir.extend_from_slice(p.as_bytes());
    }
    let real = std::fs::canonicalize(std::ffi::OsStr::from_bytes(&dir)).map_or(dir, |p| p.as_os_str().as_bytes().to_vec());
    Some((if real == b"/" { Vec::new() } else { real }, rest))
}

/// The extensions a glob's name part allows, if it names them all (`*.rs`,
/// `*.{ts,tsx}`): they narrow the search before any path is built.
fn glob_exts(g: &str) -> Vec<Vec<u8>> {
    let name = g.rsplit('/').next().unwrap_or(g);
    let Some(rest) = name.strip_prefix("*.") else { return Vec::new() };
    let list = match rest.strip_prefix('{').and_then(|r| r.strip_suffix('}')) {
        Some(list) => list,
        None if rest.contains(',') => return Vec::new(),
        None => rest,
    };
    let exts: Vec<Vec<u8>> = list.split(',').map(|e| e.to_ascii_lowercase().into_bytes()).collect();
    let plain = exts.iter().all(|e| !e.is_empty() && e.iter().all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'));
    if plain { exts } else { Vec::new() }
}

/// The path regex folds Unicode, but extension slots fold only ASCII.
/// Include the two extra spellings of ASCII letters, abandoning the
/// prefilter if the combinations would be expensive.
fn folded_glob_exts(g: &str) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for ext in glob_exts(g) {
        let start = out.len();
        out.push(ext);
        for i in (0..out[start].len()).rev() {
            let other = match out[start][i] {
                b's' => "ſ",
                b'k' => "K",
                _ => continue,
            };
            if out.len() > 32 {
                return Vec::new();
            }
            for j in start..out.len() {
                let e = &out[j];
                out.push([&e[..i], other.as_bytes(), &e[i + 1..]].concat());
            }
        }
    }
    out
}

/// Content search. The pattern comes from `pattern` (+ `mode`), `patterns`
/// (any of these literals) or from a `grep:`/`regex:`/`sym:` filter in `q`;
/// the rest of the query narrows which files are read, or `file` names the
/// one to read. Also: `case`, `context` / `before` / `after` (lines around
/// matches), `defs` (mark definitions),
/// `cursor` (the `next` of the page before; with `offset`, globs or `git:`
/// the `next` is an offset instead).
fn grep(v: &Value, cx: &Ctx) -> Result<Value, String> {
    let engine = &cx.engine;
    let (mut q, sels) = parse_request(v, engine.home())?;
    let mut x = Extras::parse(v, &mut q, sels, false, true, engine.home())?;
    let mode = match v.get("mode").and_then(Value::as_str) {
        Some("regex") => GrepMode::Regex,
        Some("symbol") => GrepMode::Symbol,
        Some("literal") => GrepMode::Literal,
        Some(m) => return Err(format!("unknown mode {m}")),
        None => q.grep_mode,
    };
    let case = match v.get("case").and_then(Value::as_str) {
        None | Some("smart") => fsearch::Case::Smart,
        Some("sensitive") => fsearch::Case::Sensitive,
        Some("insensitive") => fsearch::Case::Insensitive,
        Some(c) => return Err(format!("unknown case {c}")),
    };
    let pattern = v.get("pattern").and_then(Value::as_str).map(str::to_string).or(q.grep.take());
    let mut g = match (v.get("patterns").and_then(Value::as_array), pattern) {
        (Some(ps), _) => fsearch::Grep::any_of(&ps.iter().filter_map(Value::as_str).collect::<Vec<_>>(), case)?,
        (None, Some(p)) => fsearch::Grep::with_case(&p, mode, case)?,
        (None, None) => return Err("grep needs a pattern".into()),
    };
    let file = v.get("file").and_then(Value::as_str).map(|f| String::from_utf8_lossy(&resolve(f, engine.home(), x.cwd.as_deref())).into_owned());
    set_sizes(v, file.is_some(), &mut g);
    if let Some(ms) = v.get("budget_ms").and_then(Value::as_u64) {
        g.budget = (ms > 0).then(|| Duration::from_millis(ms));
    }
    g.defs = v.get("defs").and_then(Value::as_bool).unwrap_or(false);
    g.skip = grep_skip(v, &mut x);
    let t = Instant::now();
    let source = |indexed| if indexed { "index" } else { "scan" };
    let (r, source, next) = if let Some(f) = &file {
        let r = fsearch::content::grep_file(&g, f.as_bytes());
        let next = r.next;
        (r, "file", next)
    } else if x.plain() {
        let (r, indexed) = engine.grep(&q, &g)?;
        let next = r.next;
        (r, source(indexed), next)
    } else if x.listed() {
        // Only the files git lists (modified...), newest first: read them.
        x.ready(cx, &q)?;
        let budget = files_first(&mut g);
        let mut paths = from_git(cx, &q.clone_for_scan(), &x, MAX_GREP);
        paths.retain(|f| listed_text(f) && x.keep(&cx.git, f.path.as_os_str().as_bytes()));
        paths.sort_by_key(|f| std::cmp::Reverse(f.mtime));
        let paths: Vec<Vec<u8>> = paths.into_iter().map(|f| f.path.as_os_str().as_bytes().to_vec()).collect();
        let r = fsearch::content::verify(&g, &paths, x.offset.saturating_add(q.limit).saturating_add(1));
        let (r, next) = read_page(&mut g, &x, q.limit, r, budget);
        (r, "scan", next)
    } else {
        x.ready(cx, &q)?;
        let limit = q.limit;
        let mut last: Option<(fsearch::GrepResult, bool)> = None;
        let budget = files_first(&mut g);
        let (files, _) = fetch_kept(
            &x,
            x.offset.saturating_add(limit),
            MAX_GREP,
            |f: &fsearch::FileMatches| x.keep(&cx.git, &f.path),
            |n| {
                if let Some((r, _)) = &mut last
                    && g.budget_start.zip(g.budget).is_some_and(|(t, b)| t.elapsed() >= b)
                {
                    r.complete = false;
                    return Ok((Vec::new(), true));
                }
                q.limit = n;
                let (mut r, indexed) = engine.grep(&q, &g)?;
                let (files, cut) = (std::mem::take(&mut r.files), !r.complete);
                // Count all read attempts, even when a shorter retry
                // leaves us showing files from an earlier search.
                if let Some((prior, _)) = &last {
                    r.read += prior.read;
                }
                last = Some((r, indexed));
                Ok((files, cut))
            },
        )?;
        let (mut r, indexed) = last.expect("page searched");
        r.files = files;
        let (r, next) = read_page(&mut g, &x, limit, r, budget);
        (r, source(indexed), next)
    };
    let files: Vec<Value> = r
        .files
        .iter()
        .map(|f| {
            let matches = f.lines.iter().zip(&f.hits).map(|((n, t), h)| {
                let mut m = json!({"line": n, "text": t, "col": h.col, "ranges": h.ranges});
                if h.def {
                    m["def"] = true.into();
                }
                if g.before > 0 {
                    m["before"] = json!(h.before);
                }
                if g.after > 0 {
                    m["after"] = json!(h.after);
                }
                m
            });
            let mut j = json!({"path": String::from_utf8_lossy(&f.path), "matches": matches.collect::<Vec<_>>()});
            if let Some(w) = x.annotate.then(|| cx.git.status(&f.path).and_then(git::word)).flatten() {
                j["git"] = w.into();
            }
            j
        })
        .collect();
    let mut out = json!({
        "ok": true,
        "took_us": t.elapsed().as_micros() as u64,
        "source": source,
        "candidates": r.candidates,
        "read": r.read,
        "complete": r.complete,
        "indexing": engine.status().content_pending,
        "files": files,
    });
    if let Some(n) = next {
        out["next"] = n.into();
    }
    Ok(out)
}

/// The share of a filtered grep's time for finding which files match, however
/// many searches that takes: the rest is for `read_page`.
const FINDING: f64 = 0.75;

/// Start the clock before choosing candidates. Reserve the rest of the
/// original budget for collecting the page's lines.
fn files_first(g: &mut fsearch::Grep) -> Option<Duration> {
    let budget = g.budget;
    g.files_only = true;
    g.budget_start = Some(Instant::now());
    g.budget = budget.map(|b| b.mul_f64(FINDING));
    budget
}

/// The page at the offset of `r`, every file so far that matches and passes
/// the filters (found by `files_only`), now read for its lines; and where
/// the next page starts. Only the page's own lines count toward `max_bytes`,
/// so a page that fills it still leaves the rest to the pages after. Reading
/// stops at the original request budget (None: no limit),
/// but not before the first file: an empty page would end the paging.
fn read_page(
    g: &mut fsearch::Grep,
    x: &Extras,
    limit: usize,
    mut r: fsearch::GrepResult,
    budget: Option<Duration>,
) -> (fsearch::GrepResult, Option<usize>) {
    let next = x.cut(&mut r.files, limit);
    let paths: Vec<Vec<u8>> = std::mem::take(&mut r.files).into_iter().map(|f| f.path).collect();
    (g.files_only, g.budget) = (false, budget);
    let mut page = fsearch::content::verify(g, &paths, paths.len());
    if page.next == Some(0) {
        // Out of time before any was read.
        g.budget = None;
        page = fsearch::content::verify(g, &paths[..1], 1);
        page.next = (paths.len() > 1).then_some(1);
        page.complete &= paths.len() == 1;
    }
    // Stopped within the page, after it, or as the search ran out of time.
    let next = page.next.map(|n| x.offset + n).or(next);
    let next = page_next(next, !r.complete, x.offset, page.files.len());
    r.read += page.read;
    (r.files, r.complete) = (page.files, r.complete && page.complete);
    (r, next)
}

/// Is a file git lists one to grep: no larger than those read in repos (JSON
/// and generated files less so than others).
fn listed_text(f: &Found) -> bool {
    f.kind & 3 == KIND_FILE && fsearch::content::repo_size_ok(f.path.as_os_str().as_bytes(), f.size)
}

/// The candidates a grep's `cursor` passes over. One that `Extras` filters
/// answers with a `next` that counts files shown: there `cursor` is the
/// offset, unless `offset` is given too.
fn grep_skip(v: &Value, x: &mut Extras) -> usize {
    let cursor = v.get("cursor").and_then(Value::as_u64).map_or(0, |n| n as usize);
    if x.plain() {
        return cursor;
    }
    if v.get("offset").is_none() {
        x.offset = cursor.min(MAX_FETCH);
    }
    0
}

/// How many lines a file (`one`: the one the request names), and how many
/// around each, a grep's request asks for; and how much it gets in all.
fn set_sizes(v: &Value, one: bool, g: &mut fsearch::Grep) {
    let num = |k: &str, max: usize| v.get(k).and_then(Value::as_u64).map(|n| n.min(max as u64) as usize);
    // One file: its matching lines, up to 200 unless told.
    g.max_per_file = num("per_file", MAX_PER_FILE).unwrap_or(if one { 200 } else { g.max_per_file });
    let around = |k: &str| num(k, MAX_CONTEXT).or(num("context", MAX_CONTEXT)).unwrap_or(0);
    (g.before, g.after) = (around("before"), around("after"));
    g.max_bytes = MAX_BYTES;
}

/// `q` is the query language; any filter key may also be given as its own
/// JSON field (`{"q": "main", "ext": "rs", "in": "~/Developer"}`). Its
/// `git:` filters come back apart (see `Extras`).
fn parse_request(v: &Value, home: &str) -> Result<(Query, Vec<(git::Sel, bool)>), String> {
    let (rest, sels) = take_git(v.get("q").and_then(Value::as_str).unwrap_or(""))?;
    let cwd = v.get("cwd").and_then(Value::as_str).map(|c| String::from_utf8_lossy(&resolve(c, home, None)).into_owned());
    let base = Some(cwd.as_deref().unwrap_or(home));
    let mut q = Query::parse_at(&rest, home, base)?;
    if let Some(obj) = v.as_object() {
        for (k, val) in obj {
            if EXTRAS.contains(&k.as_str()) {
                continue;
            }
            if k == "limit" {
                q.limit = val.as_u64().ok_or("limit must be a number")? as usize;
            } else {
                let s = match val {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                q.filter_at(k, &s, home, base)?;
            }
        }
    }
    // However it was given: a page fetched past it would be empty anyway.
    q.limit = q.limit.min(MAX_FETCH);
    Ok((q, sels))
}

/// A query's `git:` words (`git:modified`, `!git:ignored`), and the rest.
#[allow(clippy::type_complexity)]
fn take_git(q: &str) -> Result<(std::borrow::Cow<'_, str>, Vec<(git::Sel, bool)>), String> {
    if !q.contains("git:") {
        return Ok((q.into(), Vec::new()));
    }
    let (mut rest, mut sels) = (Vec::new(), Vec::new());
    for w in fsearch::query::raw_words(q) {
        let word = w.replace('"', "");
        let (neg, b) = word.strip_prefix('!').map_or((false, &word[..]), |b| (true, b));
        match b.strip_prefix("git:") {
            Some(v) => {
                let sel =
                    git::Sel::parse(v).ok_or(format!("unknown git status {v}: modified, untracked, staged, clean, ignored, tracked or conflict"))?;
                sels.push((sel, neg));
            }
            None => rest.push(w),
        }
    }
    Ok((rest.join(" ").into(), sels))
}

fn kind_name(k: u8) -> &'static str {
    match k & 3 {
        KIND_FILE => "file",
        KIND_DIR => "dir",
        KIND_LINK => "link",
        _ => "other",
    }
}

/// Connect to the daemon, starting it if it isn't running.
pub fn connect(dir: &Path) -> std::io::Result<UnixStream> {
    let sock = socket_path(dir);
    match UnixStream::connect(&sock) {
        Ok(s) => return Ok(s),
        // Too long for a socket (a long HOME): no daemon could listen there.
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => return Err(std::io::Error::new(e.kind(), format!("{}: {e}", sock.display()))),
        Err(_) => {}
    }
    let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("daemon.log"))?;
    use std::os::unix::process::CommandExt;
    let mut cmd = std::process::Command::new(std::env::current_exe()?);
    // Own session: closing the terminal that started it doesn't kill it.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    // Set here too, so the daemon a search starts needn't restart itself
    // in it (main.rs `space_efficient`): 4 ms off that first answer.
    cmd.env("MallocSpaceEfficient", "1");
    cmd.arg("serve").stdin(std::process::Stdio::null()).stdout(log.try_clone()?).stderr(log).spawn()?;
    for _ in 0..1500 {
        std::thread::sleep(Duration::from_millis(2));
        if let Ok(s) = UnixStream::connect(&sock) {
            return Ok(s);
        }
    }
    UnixStream::connect(&sock)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn stop_reports_lock_open_errors() {
        let file = std::env::current_exe().unwrap();
        assert!(stop(&file).is_err());
        let missing = std::env::temp_dir().join(format!("fsearch-absent-{}", std::process::id()));
        assert!(stop(&missing).is_ok());
    }

    #[test]
    fn recent_applies_git_filters() {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!("fsearch-recent-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lock = std::fs::File::create(dir.join("daemon.lock")).unwrap();
        assert!(try_lock(&lock));
        let home = dir.to_str().unwrap();
        let engine = Engine::start(Options { dir: dir.clone(), home: home.into(), skip: Some(Vec::new()) }).unwrap();
        let file = dir.join("猫.rs");
        std::fs::write(&file, "").unwrap();
        let history = dir.join("frecency");
        std::fs::write(&history, format!("1\t{}\t{}\n", fsearch::query::now_secs(), file.display())).unwrap();
        let cx = Ctx { engine, git: Git::new(home), frecency: Frecency::load(history) };
        let count = |q| {
            let Reply::Hits(h, ..) = run(&json!({"op":"recent", "q":q, "in":home}), &cx).unwrap() else { panic!() };
            h.len()
        };
        let counts = (count(""), count("git:staged"), count("!git:staged"));
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(counts, (1, 0, 1));
    }

    #[test]
    fn near() {
        let n = |a: &str, b: &str| nearness(a.as_bytes(), b.as_bytes());
        assert_eq!((n("/p/src/a.rs", "/p/src/b.rs"), n("/p/src/a.rs", "/p/src/a.rs")), (12, -20));
        assert_eq!((n("/p/src/a.rs", "/p/src/ui/c.rs"), n("/p/src/a.rs", "/p/docs/x.md"), n("/p/a/b/c/d.rs", "/q/e.rs")), (9, 6, 0));
    }

    /// Every search gets at most MAX_FETCH results, however it asks, and a
    /// grep a bounded number of lines.
    #[test]
    fn request_sizes_are_bounded() {
        let limit = |v: Value| parse_request(&v, "/h").unwrap().0.limit;
        assert_eq!(limit(json!({"q": "a", "limit": 5_000_000})), MAX_FETCH);
        assert_eq!(limit(json!({"q": "a limit:5000000"})), MAX_FETCH);
        assert_eq!((limit(json!({"q": "a limit:7"})), limit(json!({"q": "a", "limit": 20}))), (7, 20));
        let sizes = |v: Value| {
            let mut g = fsearch::Grep::with_case("x", GrepMode::Literal, fsearch::Case::Smart).unwrap();
            set_sizes(&v, true, &mut g);
            assert_eq!(g.max_bytes, MAX_BYTES);
            (g.max_per_file, g.before, g.after)
        };
        assert_eq!(sizes(json!({"per_file": u64::MAX, "context": u64::MAX})), (MAX_PER_FILE, MAX_CONTEXT, MAX_CONTEXT));
        assert_eq!(sizes(json!({"per_file": 1000, "before": 2, "after": u64::MAX})), (1000, 2, MAX_CONTEXT));
        assert_eq!(sizes(json!({})), (200, 0, 0));
    }

    /// A line past MAX_LINE is an error, not read to its end.
    #[test]
    fn long_request_lines_are_refused() {
        let mut long = std::io::repeat(b'x').take(4 * MAX_LINE as u64);
        let r = read_request(&mut BufReader::new(&mut long));
        assert!(r.is_err() && long.limit() > 2 * MAX_LINE as u64, "{} bytes left", long.limit());
        let mut two = BufReader::new(&b"{\"a\":1}\n{}"[..]);
        let lines: Vec<String> = std::iter::repeat_with(|| read_request(&mut two).unwrap()).take(3).collect();
        assert_eq!(lines, ["{\"a\":1}\n", "{}", ""]);
    }

    /// Past the most connections, one more is turned away with an error;
    /// once one closes, the next is served.
    #[test]
    fn connections_are_bounded() {
        let sock = std::env::temp_dir().join(format!("fs-conns-{}", std::process::id()));
        let _ = std::fs::remove_file(&sock);
        let listener = UnixListener::bind(&sock).unwrap();
        std::thread::spawn(move || {
            accept(&listener, 2, |mut c| {
                let mut r = BufReader::new(c.try_clone().unwrap());
                while read_request(&mut r).is_ok_and(|l| !l.is_empty()) && c.write_all(b"served\n").is_ok() {}
            })
        });
        let ask = || {
            let mut c = UnixStream::connect(&sock).unwrap();
            // (One turned away may be closed before either of these.)
            let _ = c.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = c.write_all(b"{}\n");
            let mut line = String::new();
            BufReader::new(&c).read_line(&mut line).unwrap();
            (c, line)
        };
        let (a, b, over) = (ask(), ask(), ask());
        assert_eq!((a.1.as_str(), b.1.as_str()), ("served\n", "served\n"));
        assert!(over.1.contains("too many connections"), "{}", over.1);
        drop(a);
        let again = (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            ask().1 == "served\n"
        });
        let _ = std::fs::remove_file(&sock);
        assert!(again);
    }

    /// An empty page does not hand back the cursor the client already sent.
    #[test]
    fn empty_page_has_no_next_cursor() {
        assert_eq!(page_next(Some(5), true, 5, 0), None);
        assert_eq!(page_next(Some(10), false, 0, 5), Some(10));
        assert_eq!(page_next(None, true, 0, 5), Some(5));
        assert_eq!(page_next(None, false, 0, 5), None);
    }

    /// A grep field selects grep. A path whose text contains `content:` does not.
    #[test]
    fn excluded_names_do_not_request_a_grep() {
        for key in ["grep", "regex", "sym", "content", "symbol"] {
            let v = json!({"q": format!("main !{key}:old")});
            let q = parse_request(&v, "/h").unwrap().0;
            assert!(q.grep.is_none() && q.tokens[1].negate);
            assert!(!is_content_query("search", &v), "{key}");
            assert!(is_content_query("search", &json!({"q": format!("!{key}:old grep:new")})));
        }
    }

    #[test]
    fn grep_field_selects_grep_and_a_path_does_not() {
        assert!(is_content_query("search", &json!({"q": "main", "grep": "foo"})));
        assert!(!is_content_query("search", &json!({"q": "path:/tmp/content:readme"})));
        assert!(is_content_query("search", &json!({"q": "main content:foo"})));
        assert!(is_content_query("grep", &json!({"q": "main"})));
        assert!(!is_content_query("search", &json!({"q": "main"})));
    }

    /// A grep's `next`, sent back as `cursor`, goes on where the page ended:
    /// it counts candidates in a plain grep, files shown in a filtered one.
    #[test]
    fn grep_cursor_is_what_next_counted() {
        let at = |extra: Value| {
            let mut v = json!({"op": "grep", "pattern": "foo", "cwd": "/"});
            v.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            let (mut q, sels) = parse_request(&v, "/h").unwrap();
            let mut x = Extras::parse(&v, &mut q, sels, false, true, "/h").unwrap();
            (grep_skip(&v, &mut x), x.offset)
        };
        assert_eq!(at(json!({"cursor": 40})), (40, 0));
        assert_eq!(at(json!({"cursor": 40, "glob": "*.rs"})), (40, 0), "part of the query");
        assert_eq!(at(json!({"cursor": 10, "ignored": false})), (0, 10));
        assert_eq!(at(json!({"cursor": 12, "glob": ["*.rs", "!tests/"]})), (0, 12));
        assert_eq!(at(json!({"cursor": 10, "q": "git:modified"})), (0, 10));
        assert_eq!(at(json!({"cursor": u64::MAX, "git": true})), (0, MAX_FETCH));
        assert_eq!(at(json!({"cursor": 10, "offset": 20})), (0, 20), "the offset counts files too");
    }

    /// Pages end where an offset can reach: a `next` past MAX_FETCH would be
    /// cut back to it, and give the same page over and over.
    #[test]
    fn no_next_past_the_last_offset() {
        assert_eq!(page_next(Some(MAX_FETCH), false, MAX_FETCH - 5, 5), Some(MAX_FETCH));
        assert_eq!(page_next(Some(MAX_FETCH + 1), false, MAX_FETCH - 5, 6), None);
        assert_eq!(page_next(None, true, MAX_FETCH, 5), None, "stopped early, too");
    }

    /// Requests answered from more files than can be paged through: every
    /// page is new, up to the last offset; past it there are none.
    #[test]
    fn paging_ends_at_the_last_offset() {
        let d = std::env::temp_dir().canonicalize().unwrap().join(format!("fsearch-last-page-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let (repo, data) = (d.join("repo"), d.join("data"));
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(&data).unwrap();
        let git = |args: &[&str], input: &str| {
            let mut c = std::process::Command::new("git");
            c.arg("-C").arg(&repo).args(args).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::null());
            let mut c = c.spawn().unwrap();
            c.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
            assert!(c.wait().unwrap().success(), "git {args:?}");
        };
        // Files git lists as deleted: hits, with none to make on disk.
        let entry = |i: usize| format!("100644 e69de29bb2d1d6434b8b29ae775ad8c2e48c5391\tf{i:05}.rs\n");
        git(&["init", "-q"], "");
        git(&["hash-object", "-w", "--stdin"], "");
        git(&["update-index", "--index-info"], &(0..MAX_FETCH + 50).map(entry).collect::<String>());
        // (An engine that follows: it never lists the disk.)
        let lock = std::fs::File::create(data.join("daemon.lock")).unwrap();
        assert!(try_lock(&lock));
        let home = "/nonexistent-fsearch-home";
        let engine = Engine::start(Options { dir: data.clone(), home: home.into(), skip: Some(Vec::new()) }).unwrap();
        let cx = Ctx { engine, git: Git::new(home), frecency: Frecency::load(data.join("frecency")) };
        let page = |offset: usize, limit: usize| {
            let v = json!({"q": "git:staged", "in": repo.to_str().unwrap(), "offset": offset, "limit": limit});
            match run(&v, &cx).unwrap() {
                Reply::Hits(h, _, next, _) => (h.into_iter().map(|f| f.path).collect::<Vec<_>>(), next),
                Reply::Value(v) => panic!("{v}"),
            }
        };
        let (before, last, past) = (page(MAX_FETCH - 10, 10), page(MAX_FETCH, 10), page(MAX_FETCH + 4, 10));
        let (none, none_later) = (page(0, 0), page(20, 0));
        drop(lock);
        let _ = std::fs::remove_dir_all(&d);
        assert_eq!((none, none_later), ((vec![], None), (vec![], None)), "limit 0 gets nowhere");
        assert_eq!((before.0.len(), before.1), (10, Some(MAX_FETCH)));
        assert_eq!((last.0.len(), last.1), (10, None), "the last page");
        assert!(last.0.iter().all(|p| !before.0.contains(p)));
        assert_eq!(past, (vec![], None), "not the last page again");
    }

    /// Run `f` on a folder holding `texts` (name and text, newest first), with
    /// an engine that follows (it never lists the disk).
    fn with_files(name: &str, texts: &[(String, String)], f: impl FnOnce(&Ctx, &str)) {
        let d = std::env::temp_dir().canonicalize().unwrap().join(format!("fsearch-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let (files, data) = (d.join("files"), d.join("data"));
        std::fs::create_dir_all(&files).unwrap();
        std::fs::create_dir_all(&data).unwrap();
        for (age, (name, text)) in texts.iter().enumerate() {
            let f = std::fs::File::create(files.join(name)).unwrap();
            (&f).write_all(text.as_bytes()).unwrap();
            f.set_modified(std::time::SystemTime::now() - Duration::from_secs(100 * age as u64)).unwrap();
        }
        let lock = std::fs::File::create(data.join("daemon.lock")).unwrap();
        assert!(try_lock(&lock));
        let home = "/nonexistent-fsearch-home";
        let engine = Engine::start(Options { dir: data.clone(), home: home.into(), skip: Some(Vec::new()) }).unwrap();
        let cx = Ctx { engine, git: Git::new(home), frecency: Frecency::load(data.join("frecency")) };
        f(&cx, files.to_str().unwrap());
        // (Held for good: the engine would take the index over.)
        std::mem::forget(lock);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A filtered grep's pages go on past MAX_BYTES: neither the files of the
    /// pages before nor those its filters leave out count toward it.
    #[test]
    fn filtered_grep_pages_past_the_byte_budget() {
        // Some 2.6 MB each with what is around its matches, so MAX_BYTES is
        // full by the seventh: were they all to count toward it, a search
        // would get to 14 at most (six done, and one in each of 8 readers'
        // hands), however those are scheduled. There are 20 of each kind.
        let text = format!("{}needle\n{}", format!("{}\n", "x".repeat(400)).repeat(1000), format!("needle {}\n", "y".repeat(400)).repeat(5));
        let names: Vec<String> = ["a", "b"].iter().flat_map(|c| (0..20).map(move |i| format!("{c}{i:02}"))).collect();
        let texts: Vec<_> = names.iter().map(|n| (format!("{n}.txt"), text.clone())).collect();
        with_files("pages", &texts, |cx, dir| {
            let pages = |extra: Value| {
                let (mut got, mut cursor) = (Vec::new(), None);
                for _ in 0..20 {
                    let mut v = json!({"op": "grep", "pattern": "needle", "in": dir, "limit": 7, "context": 1000, "per_file": 100, "budget_ms": 0});
                    v.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
                    if let Some(c) = cursor {
                        v["cursor"] = c;
                    }
                    let r = grep(&v, cx).unwrap();
                    let bytes = r["files"].to_string().len();
                    assert!(bytes < MAX_BYTES + (1 << 20), "{bytes} bytes in a page");
                    got.extend(r["files"].as_array().unwrap().iter().map(|f| f["path"].as_str().unwrap()[dir.len() + 1..][..3].to_string()));
                    match r.get("next") {
                        Some(n) => cursor = Some(n.clone()),
                        None => break,
                    }
                }
                got
            };
            assert_eq!(pages(json!({"ignored": false})), names);
            assert_eq!(pages(json!({"glob": ["*.txt", "!a*"]})), names[20..]);
        });
    }

    #[test]
    fn filtered_grep_charges_candidate_selection_to_discovery() {
        with_files("selection", &[("a.txt".into(), "needle".into())], |cx, dir| {
            let (q, _) = parse_request(&json!({"in": dir}), "/h").unwrap();
            let mut g = fsearch::Grep::new("needle", GrepMode::Literal).unwrap();
            g.budget = Some(Duration::from_millis(20));
            let _ = files_first(&mut g);
            // Stand in for a slow listing between setting the budget and verification.
            *g.budget_start.as_mut().unwrap() -= Duration::from_millis(25);
            let (r, _) = cx.engine.grep(&q, &g).unwrap();
            assert_eq!(r.candidates, 1);
            assert_eq!((r.read, r.complete, r.next), (0, false, Some(0)));
        });
    }

    #[test]
    fn filtered_grep_counts_reads_across_retries() {
        let texts: Vec<_> = (0..19).map(|i| (format!("f{i}.txt"), "needle".into())).collect();
        with_files("reads", &texts, |cx, dir| {
            let v = json!({"pattern": "needle", "in": dir, "glob": ["*.txt", "!f[1-9]*"], "limit": 1, "budget_ms": 0});
            let r = grep(&v, cx).unwrap();
            assert_eq!(r["files"].as_array().unwrap().len(), 1);
            // First fetch stops at 18 matches (another reader may have taken
            // the last file), then all 19 are searched and one is read for lines.
            assert!((38..=39).contains(&r["read"].as_u64().unwrap()), "{}", r["read"]);
        });
    }

    /// With no time left for its lines, a filtered grep's page still has a
    /// file, whole, and says where to go on.
    #[test]
    fn filtered_grep_page_out_of_time_has_a_next() {
        let texts = ["a", "b", "c", "d"].map(|n| (n.to_string(), "needle 1\nneedle 2\n".to_string()));
        with_files("late", &texts, |_, dir| {
            let v = json!({"op": "grep", "pattern": "needle", "in": dir, "ignored": false, "offset": 1});
            let (mut q, sels) = parse_request(&v, "/h").unwrap();
            let x = Extras::parse(&v, &mut q, sels, false, true, "/h").unwrap();
            let paths: Vec<String> = texts.iter().map(|(n, _)| format!("{dir}/{n}")).collect();
            let page = |of: usize, left: Option<Duration>| {
                let mut g = fsearch::Grep::with_case("needle", GrepMode::Literal, fsearch::Case::Smart).unwrap();
                g.budget = None;
                let _ = files_first(&mut g);
                let r = fsearch::content::verify(&g, &paths[..of], of);
                assert!(r.files.len() == of && r.files.iter().all(|f| f.lines.len() == 1));
                let (r, next) = read_page(&mut g, &x, 2, r, left);
                assert_eq!(r.read, of + r.files.len(), "discovery plus page reads");
                assert!(r.files.iter().all(|f| f.lines.len() == 2));
                (r.files.iter().map(|f| f.path.last().copied().unwrap() as char).collect::<String>(), next, r.complete)
            };
            assert_eq!(page(4, None), ("bc".into(), Some(3), true));
            assert_eq!(page(4, Some(Duration::ZERO)), ("b".into(), Some(2), false));
            assert_eq!(page(2, Some(Duration::ZERO)), ("b".into(), None, true), "it was the last");
            assert_eq!(page(1, Some(Duration::ZERO)), ("".into(), None, true), "past the last");
        });
    }

    /// Finds "needle", but looks through `slow_lines` slowly (it takes too
    /// many states for a DFA).
    const SLOW: &str = "needle|a[ab]{60}c";

    fn slow_lines(n: usize) -> String {
        let mut x = 1u32;
        let mut letter = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            if x & 1 == 0 { 'a' } else { 'b' }
        };
        (0..n).map(|_| (0..99).map(|_| letter()).chain(['\n']).collect::<String>()).collect()
    }

    /// Searches repeated because a filter left too few share one time
    /// budget, and one it cuts short loses nothing found before.
    #[test]
    fn filtered_grep_retries_share_the_time_budget() {
        // Every file is slow to find; the filter keeps the first alone. So 18
        // are searched, then 144, then all 300: 462 reads.
        // (Much shorter, and the regex isn't slow in them yet.)
        let text = format!("{}needle\n", slow_lines(150));
        let name = |i| if i == 0 { "b.txt".to_string() } else { format!("a{i:03}.txt") };
        let texts: Vec<_> = (0..300).map(|i| (name(i), text.clone())).collect();
        with_files("retries", &texts, |cx, dir| {
            let ask = |budget: Duration| {
                let v = json!({
                    "op": "grep", "pattern": SLOW, "mode": "regex", "in": dir, "glob": ["*.txt", "!a*"],
                    "limit": 1, "budget_ms": budget.as_millis() as u64,
                });
                let t = Instant::now();
                (grep(&v, cx).unwrap(), t.elapsed())
            };
            // (The first lists the folder too.)
            ask(Duration::from_millis(1));
            // (The best of two, here and below: other tests take turns on
            // the cores.)
            let (all, whole) = (0..2).map(|_| ask(Duration::ZERO)).min_by_key(|r| r.1).unwrap();
            assert_eq!((all["files"].as_array().unwrap().len(), &all["complete"]), (1, &json!(true)));
            // 240 reads' time, 180 of them for finding files: with that much
            // for each search, they'd take 18 + 144 + 180.
            let budget = whole * 240 / 462;
            let tries: Vec<Duration> = (0..2)
                .map(|_| {
                    let (r, took) = ask(budget);
                    assert_eq!((&r["files"], &r["complete"], &r["next"]), (&all["files"], &json!(false), &json!(1)));
                    took
                })
                .collect();
            assert!(tries.iter().min().unwrap() < &(budget * 6 / 5), "took {tries:?}, given {budget:?}; all in {whole:?}");
        });
    }

    /// A repeated search that runs out of time before it gets as far as the
    /// one before gives what that one found, and says it was cut short.
    #[test]
    fn fetch_cut_short_keeps_what_was_found_before() {
        let v = json!({"op": "grep", "pattern": "x", "glob": ["*.rs", "!a*"]});
        let (mut q, sels) = parse_request(&v, "/h").unwrap();
        let x = Extras::parse(&v, &mut q, sels, false, true, "/h").unwrap();
        let fetch = |second: usize| {
            let mut sizes = vec![second];
            let mut first = true;
            let search = |n: usize| {
                let cut = !std::mem::take(&mut first);
                let n = if cut { sizes.pop().expect("no third search") } else { n };
                Ok(((0..n).collect::<Vec<usize>>(), cut))
            };
            fetch_kept(&x, 5, 1000, |i| i % 10 == 0, search).unwrap()
        };
        // The first gets 26: 0, 10 and 20 pass.
        assert_eq!(fetch(0), (vec![0, 10, 20], true));
        assert_eq!(fetch(15), (vec![0, 10, 20], true));
        assert_eq!(fetch(45), (vec![0, 10, 20, 30, 40], true));
    }

    /// Reading a filtered grep's page for its lines stops at the request's
    /// `budget_ms` too, and the next page goes on from there.
    #[test]
    fn filtered_grep_page_keeps_to_the_time_budget() {
        // The first match is found at once; looking for more is slow.
        let slow = slow_lines(1000);
        let texts: Vec<_> = (0..60).map(|i| (format!("f{i:02}.txt"), format!("needle\n{slow}"))).collect();
        with_files("budget", &texts, |cx, dir| {
            let ask = |budget: Duration, cursor: usize| {
                let v = json!({
                    "op": "grep", "pattern": SLOW, "mode": "regex", "in": dir, "ignored": false,
                    "limit": 60, "budget_ms": budget.as_millis() as u64, "cursor": cursor,
                });
                let t = Instant::now();
                (grep(&v, cx).unwrap(), t.elapsed())
            };
            // (The first lists the folder too.)
            ask(Duration::from_millis(1), 0);
            let (all, whole) = ask(Duration::ZERO, 0);
            let all = all["files"].as_array().unwrap();
            assert_eq!(all.len(), 60);
            let budget = whole / 4;
            let (r, took) = ask(budget, 0);
            let n = r["files"].as_array().unwrap().len();
            assert!((1..60).contains(&n) && took < whole * 2 / 3, "{n} files in {took:?}, given {budget:?}; all in {whole:?}");
            assert_eq!((&r["complete"], &r["next"]), (&json!(false), &json!(n)));
            let (rest, _) = ask(Duration::ZERO, n);
            assert_eq!(rest["files"].as_array().unwrap()[..], all[n..]);
        });
    }

    /// Routing, `git:` words and the query parser split a query alike: at
    /// whitespace outside quotes.
    #[test]
    fn quoted_words_stay_whole() {
        let (rest, sels) = take_git(r#"grep:"TODO git:xyz" main git:m"#).unwrap();
        assert_eq!((rest.as_ref(), sels), (r#"grep:"TODO git:xyz" main"#, vec![(git::Sel::Modified, false)]));
        assert_eq!(take_git("a\tgit:m").unwrap().1.len(), 1);
        assert_eq!(take_git(r#""git:m" !git:i"#).unwrap().1, [(git::Sel::Modified, false), (git::Sel::Ignored, true)]);
        let grep = |q: &str| is_content_query("search", &json!({"q": q}));
        assert!(!grep(r#""foo content:bar""#) && !grep(r#"path:"a grep:b""#));
        assert!(grep(r#""grep:fn main""#) && grep(r#"grep:"a b""#));
        // What is routed to a grep has its pattern found by the parser.
        let q = "src\tgrep:\"a\tb\"";
        assert!(grep(q));
        assert_eq!(parse_request(&json!({"q": q}), "/h").unwrap().0.grep.as_deref(), Some("a\tb"));
    }

    /// `file`, `open`, `near`, and `cwd` join a relative path to the request cwd, else home.
    /// Only `~` and `~/` expand.
    #[test]
    fn relative_paths_use_cwd_and_tilde_is_only_home() {
        let d = std::env::temp_dir().join(format!("fsearch-resolve-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let home = d.join("home");
        let cwd = d.join("proj");
        std::fs::create_dir_all(home.join("src")).unwrap();
        std::fs::create_dir_all(cwd.join("src")).unwrap();
        std::fs::write(home.join("src/main.rs"), "h").unwrap();
        std::fs::write(cwd.join("src/main.rs"), "c").unwrap();
        std::fs::create_dir_all(home.join("work")).unwrap();
        let home = home.canonicalize().unwrap();
        let cwd = cwd.canonicalize().unwrap();
        let home_s = home.to_str().unwrap();
        let cwd_b = cwd.as_os_str().as_bytes();
        let rel = resolve("src/main.rs", home_s, Some(cwd_b));
        assert_eq!(rel, cwd.join("src/main.rs").canonicalize().unwrap().as_os_str().as_bytes());
        let tilde = resolve("~/src/main.rs", home_s, Some(cwd_b));
        assert_eq!(tilde, home.join("src/main.rs").canonicalize().unwrap().as_os_str().as_bytes());
        assert_eq!(resolve("~", home_s, Some(cwd_b)), home.as_os_str().as_bytes());
        let other = resolve("~other/x", home_s, Some(cwd_b));
        assert_ne!(other, home.join("other/x").as_os_str().as_bytes(), "tilde-user was joined onto home");
        assert_eq!(resolve("work", home_s, None), home.join("work").canonicalize().unwrap().as_os_str().as_bytes());
        let abs = cwd.join("src/main.rs");
        assert_eq!(resolve(abs.to_str().unwrap(), home_s, None), abs.canonicalize().unwrap().as_os_str().as_bytes());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A relative `in:` is a folder of the request's cwd (else of home), not
    /// of wherever the daemon was started.
    #[test]
    fn relative_scope_uses_the_request_cwd() {
        let d = std::env::temp_dir().join(format!("fsearch-scope-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        for p in ["a", "b", "home"] {
            // (The daemon's own cwd, here the repo, has a src too.)
            std::fs::create_dir_all(d.join(p).join("src")).unwrap();
        }
        let d = d.canonicalize().unwrap();
        let at = |p: &str| d.join(p).to_str().unwrap().to_string();
        let home = at("home");
        let scope = |v: Value| String::from_utf8(parse_request(&v, &home).unwrap().0.scope.unwrap()).unwrap();
        let mut got = Vec::new();
        for p in ["a", "b"] {
            got.push((scope(json!({"q": "in:src main", "cwd": at(p)})), at(&format!("{p}/src"))));
            got.push((scope(json!({"q": "main", "in": "src", "cwd": at(p)})), at(&format!("{p}/src"))));
            got.push((scope(json!({"q": "in:. main", "cwd": at(p)})), at(p)));
            got.push((scope(json!({"q": "in:~/src main", "cwd": at(p)})), at("home/src")));
            got.push((scope(json!({"q": format!("in:{} main", at("b/src")), "cwd": at(p)})), at("b/src")));
        }
        got.push((scope(json!({"q": "in:src main"})), at("home/src")));
        let _ = std::fs::remove_dir_all(&d);
        for (got, want) in got {
            assert_eq!(got, want);
        }
    }

    /// A glob's literal folders are followed through symlinks, as the index
    /// has them, and it stays anchored there.
    #[test]
    fn globs_follow_a_symlinked_folder() {
        let d = std::env::temp_dir().join(format!("fsearch-globlink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("real/ui")).unwrap();
        std::fs::create_dir_all(d.join("p")).unwrap();
        std::os::unix::fs::symlink("../real", d.join("p/src")).unwrap();
        let d = d.canonicalize().unwrap();
        let at = |p: &str| d.join(p).to_str().unwrap().to_string();
        let kept = |globs: Value, path: &str| {
            let v = json!({"q": "", "cwd": at("p"), "glob": globs});
            let (mut q, sels) = parse_request(&v, "/h").unwrap();
            let x = Extras::parse(&v, &mut q, sels, false, false, "/h").unwrap();
            let p = at(path).into_bytes();
            q.path_re.is_none_or(|re| re.is_match(&p)) && x.globs.iter().all(|(re, neg)| re.is_match(&p) != *neg)
        };
        let got = [
            kept(json!("src/*.rs"), "real/a.rs"),
            kept(json!("./src/**/*.rs"), "real/ui/a.rs"),
            kept(json!(at("p/src/*.rs")), "real/a.rs"),
            kept(json!(["*.rs", "src/ui/*"]), "real/ui/a.rs"),
            // Not these.
            kept(json!("src/*.rs"), "real/ui/a.rs"),
            kept(json!("src/*.rs"), "p/a.rs"),
            kept(json!("!src/*.rs"), "real/a.rs"),
        ];
        let _ = std::fs::remove_dir_all(&d);
        // (`*.rs` is about the cwd: what is behind the link is not below it.)
        assert_eq!(got, [true, true, true, false, false, false, false]);
    }

    /// A grep of the files git lists reads those the index holds in a repo:
    /// up to 10 MB, not the 1 MB of files elsewhere.
    #[test]
    fn listed_files_have_the_repo_size_cap() {
        let f = |kind, size| listed_text(&Found { path: "/p/a.rs".into(), kind, size, mtime: 0, score: 0 });
        assert!(f(KIND_FILE, 2 << 20) && f(KIND_FILE, fsearch::content::MAX_REPO_FILE));
        assert!(!f(KIND_FILE, fsearch::content::MAX_REPO_FILE + 1) && !f(fsearch::walk::KIND_DIR, 0));
        // Past 1 MB, not those the index leaves out by name; up to it, all
        // that git lists, as ever.
        let named = |name: &str, size| listed_text(&Found { path: format!("/p/{name}").into(), kind: KIND_FILE, size, mtime: 0, score: 0 });
        for name in ["log.jsonl", "data.json", "a.ndjson", "app.min.js", "Cargo.lock", "clip.mp4"] {
            assert_eq!((named(name, 1000), named(name, 2 << 20)), (true, false), "{name}");
        }
    }

    #[test]
    fn recreated_git_file_uses_real_metadata() {
        let file = std::env::current_exe().unwrap();
        let path = file.as_os_str().as_bytes();
        let empty = Query::parse("size:<1", "/h").unwrap();
        assert!(found_git(&empty, path, git::DELETED).is_none());
        let present = Query::parse("size:>0", "/h").unwrap();
        assert_eq!(found_git(&present, path, git::DELETED).unwrap().size, file.metadata().unwrap().len());
    }

    #[test]
    fn deleted_git_file_under_a_regular_file_is_a_hit() {
        let file = std::env::current_exe().unwrap().join("fsearch-deleted.rs");
        let path = file.as_os_str().as_bytes();
        let q = Query::parse("fsearch-deleted", "/h").unwrap();
        assert!(found_git(&q, path, git::DELETED).is_some());
        assert!(found_git(&q, path, git::MODIFIED).is_none());
    }

    /// A deleted path still matches `git:modified`. A missing modified path does not.
    #[test]
    fn deleted_git_file_is_a_hit() {
        let q = Query::parse("fsearch-deleted", "/h").unwrap();
        let p = b"/no/such/fsearch-deleted.rs";
        assert!(found_git(&q, p, git::DELETED).is_some());
        assert!(found_git(&q, p, git::MODIFIED).is_none());
    }

    #[test]
    fn glob_classes_stay_in_one_component() {
        let re = glob_regex("a[!x]b", b"/p").unwrap();
        assert!(re.is_match(b"/p/a-b"));
        assert!(!re.is_match(b"/p/a/b"));
        let re = glob_regex("a[.-0]b", b"/p").unwrap();
        assert!(re.is_match(b"/p/a0b"));
        assert!(!re.is_match(b"/p/a/b"));
    }

    #[test]
    fn root_globs_use_one_separator() {
        for g in ["*.rs", "**/*.rs", "src/*.rs"] {
            assert!(glob_regex(g, b"/").unwrap().is_match(b"/src/a.rs"), "{g}");
        }
        assert!(glob_regex("/../*.rs", b"/").unwrap().is_match(b"/a.rs"));
    }

    #[test]
    fn glob_prefilter_keeps_unicode_case_matches() {
        for (glob, path) in [("*.rs", "/p/a.rſ"), ("*.{md,KS}", "/p/a.Kſ"), ("*.kkkkkkkk", "/p/a.Kkkkkkkk")] {
            let mut q = Query::parse("", "/h").unwrap();
            Extras::parse(&json!({"glob":glob}), &mut q, vec![], false, false, "/h").unwrap();
            assert!(q.path_re.as_ref().unwrap().is_match(path.as_bytes()));
            assert!(q.match_path(path.as_bytes(), KIND_FILE, 1, 1).is_some(), "{glob}");
        }
    }

    #[test]
    fn literal_comma_in_extension() {
        assert!(glob_regex("*.rs,md", b"/p").unwrap().is_match(b"/p/a.rs,md"));
        assert!(glob_exts("*.rs,md").is_empty());
        assert_eq!(glob_exts("*.{rs,md}"), [b"rs", b"md"]);
    }
}
