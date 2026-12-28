//! Content freshness rig: how soon text written to a file is greppable, in
//! a real engine (FSEvents, the content worker).
//!
//!   fresh <data dir> <home> <trials>
//!
//! The engine's "whole disk" is just the path down to `<home>` (every other
//! folder on the way is skipped), so `<home>` should be a small scratch
//! folder. Each trial writes a new token, alternately into a new file and
//! appended to a file the index already holds, then greps until it is found.

use fsearch::{Engine, Grep, GrepMode, Options, Query};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (data, home, trials) = (PathBuf::from(&a[0]), a[1].clone(), a[2].parse::<usize>().unwrap());
    assert!(!data.exists(), "{} exists: use a fresh data dir", data.display());
    let mut skip = Vec::new();
    let mut at = PathBuf::from("/");
    for comp in Path::new(&home).components().skip(1) {
        let next = at.join(comp);
        skip.extend(std::fs::read_dir(&at).unwrap().flatten().map(|e| e.path()).filter(|p| *p != next));
        at = next;
    }
    let old = held_file(Path::new(&home));
    let e = Engine::start(Options { dir: data, home: home.clone(), skip: Some(skip) }).unwrap();
    let t0 = Instant::now();
    loop {
        let s = e.status();
        if s.ready && s.content_docs > 0 && s.content_pending == 0 {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(120), "no content index after 2 min");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Let the first sync's own FSEvents settle.
    std::thread::sleep(Duration::from_secs(3));
    let mut ms = Vec::new();
    for trial in 0..trials {
        let token = format!("zqfresh{trial}x{}", t0.elapsed().as_nanos());
        let path = if trial % 2 == 0 { Path::new(&home).join(format!("new-{trial}.txt")) } else { old.clone() };
        let t = Instant::now();
        append_token(&path, &token);
        let (g, q) = (Grep::new(&token, GrepMode::Literal).unwrap(), Query::parse("", &home).unwrap());
        let found = loop {
            if e.grep(&q, &g).is_ok_and(|(r, _)| !r.files.is_empty()) {
                break Some(t.elapsed());
            }
            if t.elapsed() > Duration::from_secs(10) {
                break None;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        ms.push(found.map_or(f64::INFINITY, |d| d.as_secs_f64() * 1e3));
        // Apart enough that each trial's write is its own change.
        std::thread::sleep(Duration::from_millis(3000));
    }
    let mut sorted = ms.clone();
    sorted.sort_by(f64::total_cmp);
    println!("{}", serde_json::json!({"trials": ms, "p50_ms": sorted[sorted.len() / 2], "max_ms": sorted[sorted.len() - 1]}));
    // Exit without dropping the engine (it has no stop).
    std::process::exit(0);
}

fn append_token(path: &Path, token: &str) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
    writeln!(file, "a line with {token} in it").unwrap();
}

#[test]
fn append_preserves_non_utf8_content() {
    let path = std::env::temp_dir().join(format!("fresh-{}", std::process::id()));
    std::fs::write(&path, b"old\xff\n").unwrap();
    append_token(&path, "token");
    let bytes = std::fs::read(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    assert_eq!(bytes, b"old\xff\na line with token in it\n");
}

fn held_file(home: &Path) -> PathBuf {
    let path = home.join("held.txt");
    // The initial wait needs an indexed document even in an empty scratch folder.
    if !path.exists() {
        append_token(&path, "initial");
    }
    path
}

#[test]
fn empty_home_has_a_file_for_the_initial_index() {
    let home = std::env::temp_dir().join(format!("fresh-home-{}", std::process::id()));
    std::fs::create_dir(&home).unwrap();
    let old = held_file(&home);
    let ready = old.is_file();
    std::fs::write(&old, "existing").unwrap();
    assert_eq!(std::fs::read(held_file(&home)).unwrap(), b"existing");
    std::fs::remove_dir_all(home).unwrap();
    assert!(ready);
}
