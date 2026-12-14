//! Exercise the app's daemon contract with a private HOME and search root.

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

struct Fixture {
    home: PathBuf,
    child: Option<Child>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        // Keep the absolute socket path below macOS's 104-byte limit.
        let home = PathBuf::from(format!("/private/tmp/fsearch-{name}-{}", std::process::id()));
        std::fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
        Self { home, child: None }
    }

    fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        // The daemon and fixture Git commands must both use this repository.
        for (name, _) in std::env::vars_os().filter(|(name, _)| name.as_encoded_bytes().starts_with(b"GIT_")) {
            cmd.env_remove(name);
        }
        cmd.env("HOME", &self.home).env("GIT_CONFIG_GLOBAL", "/dev/null").env("GIT_CONFIG_SYSTEM", "/dev/null").env_remove("XPC_SERVICE_NAME");
        cmd
    }

    fn start(&mut self, root: &Path) {
        self.stop();
        self.child = Some(self.command(env!("CARGO_BIN_EXE_fsearch")).arg("serve").env("FSEARCH_ROOT", root).spawn().unwrap());
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            child.wait().unwrap();
        }
    }

    fn git(&self, repo: &Path, args: &[&str]) {
        let out = self.command("git").arg("-C").arg(repo).args(args).output().unwrap();
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }

    fn repo(&self) -> PathBuf {
        let repo = self.home.join("repo");
        std::fs::create_dir_all(repo.join("src")).unwrap();
        self.git(&repo, &["init", "-q"]);
        repo
    }

    fn request(&self, request: &Value) -> Option<Value> {
        let socket = fsearch::default_dir(self.home.to_str().unwrap()).join("fsearch.sock");
        let mut stream = UnixStream::connect(&socket).ok()?;
        // The daemon can wait up to five seconds for a Git snapshot.
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        writeln!(stream, "{request}").unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        Some(serde_json::from_str(&line).unwrap())
    }

    fn until(&mut self, request: Value, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut response = Value::Null;
        loop {
            assert!(self.child.as_mut().unwrap().try_wait().unwrap().is_none(), "daemon exited");
            if let Some(reply) = self.request(&request) {
                response = reply;
                if response["ok"] == true && done(&response) {
                    return response;
                }
            }
            assert!(Instant::now() < deadline, "{request} timed out, last reply {response}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop();
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

#[test]
fn single_file_grep_uses_original_scope_before_glob_narrowing() {
    let mut f = Fixture::new("grep-base");
    let root = f.home.join("root");
    std::fs::create_dir_all(root.join("src/src")).unwrap();
    let expected = root.join("src/alpha.txt");
    std::fs::write(&expected, "which original\n").unwrap();
    std::fs::write(root.join("src/src/alpha.txt"), "which nested\n").unwrap();
    f.start(&root);
    let req = json!({"op":"grep","in":root,"glob":"src/*.txt","file":"src/alpha.txt","pattern":"which"});
    let r = f.until(req, |_| true);
    assert_eq!(r["files"][0]["path"], json!(expected));
    assert_eq!(r["files"][0]["matches"][0]["text"], "which original");
}

#[test]
fn unscoped_git_filters_load_repos_discovered_by_annotations() {
    let mut f = Fixture::new("git-load");
    let repo = f.repo();
    let file = repo.join("quizzicalleaf.txt");
    std::fs::write(&file, "leaf\n").unwrap();
    f.start(&repo);
    f.until(json!({"q":"quizzicalleaf","git":true}), |r| r["hits"][0]["path"] == json!(file));
    let r = f.until(json!({"q":"git:modified","git":true,"kind":"file"}), |_| true);
    assert_eq!(r["hits"][0]["path"], json!(file));
    assert_eq!(r["hits"][0]["git"], "untracked");
}

#[test]
fn unscoped_tracked_filter_loads_a_discovered_repo_before_filtering() {
    let mut f = Fixture::new("tracked");
    let repo = f.repo();
    let file = repo.join("trackedleaf.txt");
    std::fs::write(&file, "leaf\n").unwrap();
    f.git(&repo, &["add", "trackedleaf.txt"]);
    f.start(&repo);
    f.until(json!({"q":"trackedleaf","git":true}), |r| r["hits"][0]["path"] == json!(file));
    let r = f.until(json!({"q":"trackedleaf git:tracked","git":true}), |_| true);
    assert_eq!(r["hits"][0]["path"], json!(file));
}

#[test]
fn unscoped_git_skips_an_invalid_repo_discovered_by_name() {
    let mut f = Fixture::new("git-bad");
    let root = f.home.join("projects");
    let valid = root.join("valid");
    let invalid = root.join("invalid");
    std::fs::create_dir_all(&valid).unwrap();
    std::fs::create_dir_all(invalid.join(".git")).unwrap();
    f.git(&valid, &["init", "-q"]);
    for dir in [&valid, &invalid] {
        std::fs::write(dir.join("repoprobe.txt"), "probe\n").unwrap();
    }
    f.start(&root);
    f.until(json!({"q":"repoprobe","git":true}), |r| r["hits"].as_array().is_some_and(|h| h.len() == 2));
    let r = f.request(&json!({"q":"git:modified","git":true,"kind":"file"})).unwrap();
    assert_eq!(r["ok"], true, "{r}");
    assert_eq!(r["hits"].as_array().unwrap().len(), 1);
    assert_eq!(r["hits"][0]["path"], json!(valid.join("repoprobe.txt")));
}

#[test]
fn unscoped_git_does_not_silently_drop_known_repos_after_sixteen() {
    let mut f = Fixture::new("git-many");
    let root = f.home.join("projects");
    for i in 0..17 {
        let repo = root.join(i.to_string());
        std::fs::create_dir_all(&repo).unwrap();
        f.git(&repo, &["init", "-q"]);
        std::fs::write(repo.join("repoprobe.txt"), "probe\n").unwrap();
    }
    f.start(&root);
    f.until(json!({"q":"repoprobe","git":true,"limit":20}), |r| r["hits"].as_array().is_some_and(|h| h.len() == 17));
    let r = f.until(json!({"q":"git:modified","kind":"file","limit":20}), |_| true);
    assert_eq!(r["hits"].as_array().map(Vec::len), Some(17), "{r}");
}

#[test]
fn collapsed_git_dir_is_intersected_with_the_root() {
    let mut f = Fixture::new("git-dir");
    let repo = f.repo();
    let root = repo.join("src/deep");
    std::fs::create_dir(&root).unwrap();
    let inside = root.join("inside.txt");
    std::fs::write(&inside, "needle\n").unwrap();
    std::fs::write(repo.join("src/outside.txt"), "needle\n").unwrap();
    f.start(&root);
    f.until(json!({"op":"status"}), |_| true);
    let r = f.until(json!({"q":"git:untracked","kind":"file","in":root}), |_| true);
    assert_eq!(r["hits"].as_array().unwrap().len(), 1);
    assert_eq!(r["hits"][0]["path"], json!(inside));
    let r = f.until(json!({"op":"grep","q":"git:modified","pattern":"needle","in":root}), |_| true);
    assert_eq!(r["files"].as_array().unwrap().len(), 1);
    assert_eq!(r["files"][0]["path"], json!(inside));
}

#[test]
fn nested_root_inherits_repo_rules_and_large_file_limit() {
    let mut f = Fixture::new("git-grep");
    let repo = f.repo();
    let root = repo.join("src");
    std::fs::write(repo.join(".gitignore"), "src/ignored.txt\n").unwrap();
    std::fs::write(repo.join(".ignore"), "src/skipped.txt\n").unwrap();
    std::fs::write(repo.join(".git/info/exclude"), "src/excluded.txt\n").unwrap();
    for name in ["visible.txt", "ignored.txt", "skipped.txt", "excluded.txt"] {
        std::fs::write(root.join(name), "nestneedle\n").unwrap();
    }
    let big = root.join("big.rs");
    std::fs::write(&big, format!("nestneedle\n{}", "ordinary line\n".repeat(80_000))).unwrap();
    f.start(&root);
    let r = f.until(json!({"op":"grep","pattern":"nestneedle"}), |r| r["source"] == "index");
    let files = r["files"].as_array().unwrap();
    assert!(files.iter().any(|v| v["path"] == json!(big)), "{r}");
    assert!(files.iter().any(|v| v["path"] == json!(root.join("visible.txt"))));
    assert_eq!(files.len(), 2, "{r}");
    assert_eq!(f.until(json!({"q":".gitignore"}), |_| true)["hits"], json!([]));
}

#[test]
fn nested_root_refreshes_inherited_rules_without_indexing_siblings() {
    let mut f = Fixture::new("git-rules");
    let repo = f.repo();
    let root = repo.join("src");
    for name in ["keep.rs", "first.rs", "second.rs", "third.rs"] {
        std::fs::write(root.join(name), "liveparentneedle\n").unwrap();
    }
    std::fs::write(repo.join("sibling.rs"), "liveparentneedle\n").unwrap();
    f.start(&root);
    let req = json!({"op":"grep","pattern":"liveparentneedle"});
    let count = |r: &Value, n| r["source"] == "index" && r["files"].as_array().is_some_and(|v| v.len() == n);
    f.until(req.clone(), |r| count(r, 4));
    std::fs::write(repo.join(".gitignore"), "src/first.rs\n").unwrap();
    std::fs::write(repo.join(".ignore"), "src/second.rs\n").unwrap();
    std::fs::write(repo.join(".git/info/exclude"), "src/third.rs\n").unwrap();
    let r = f.until(req.clone(), |r| count(r, 1));
    assert_eq!(r["files"][0]["path"], json!(root.join("keep.rs")));
    std::fs::remove_file(repo.join(".gitignore")).unwrap();
    std::fs::remove_file(repo.join(".ignore")).unwrap();
    std::fs::write(repo.join(".git/info/exclude"), "").unwrap();
    f.until(req, |r| count(r, 4));
    assert_eq!(f.until(json!({"q":"sibling.rs"}), |_| true)["hits"], json!([]));
}

#[test]
fn scoped_restart_does_not_restore_excluded_descendants_during_replay() {
    let mut f = Fixture::new("rule-replay");
    let root = f.home.join("projects");
    let repo = root.join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    f.git(&repo, &["init", "-q"]);
    let checkout = root.join("checkout");
    std::fs::create_dir_all(checkout.join("inner")).unwrap();
    for file in [checkout.join("inner/linked.rs"), repo.join("src/ignored.rs"), repo.join("src/keep.rs")] {
        std::fs::write(file, "replayneedle\n").unwrap();
    }
    f.start(&root);
    let grep = json!({"op":"grep","pattern":"replayneedle"});
    let count = |r: &Value, n| r["source"] == "index" && r["files"].as_array().is_some_and(|v| v.len() == n);
    f.until(grep.clone(), |r| count(r, 3));
    std::fs::write(checkout.join(".git"), "gitdir: ../repo/.git/worktrees/checkout\n").unwrap();
    std::fs::write(repo.join(".gitignore"), "src/ignored.rs\n").unwrap();
    f.until(grep.clone(), |r| count(r, 1));
    // The persisted content is newer than the name index. A restart must
    // not put deleted content entries back while the FSEvents log replays.
    f.start(&root);
    f.until(json!({"q":".gitignore"}), |r| r["hits"][0]["path"] == json!(repo.join(".gitignore")));
    let r = f.until(grep, |_| true);
    assert!(count(&r, 1), "{r}");
    assert_eq!(r["files"][0]["path"], json!(repo.join("src/keep.rs")));
}

#[test]
fn nested_root_observes_git_index_changes_without_a_worktree_edit() {
    check_index_updates("git-index", false);
}

#[test]
fn nested_root_observes_a_separate_git_index() {
    check_index_updates("git-file", true);
}

fn check_index_updates(name: &str, separate: bool) {
    let mut f = Fixture::new(name);
    let repo = f.repo();
    if separate {
        f.git(&repo, &["init", "-q", "--separate-git-dir=../metadata"]);
    }
    let root = repo.join("src");
    let file = root.join("sample.txt");
    std::fs::write(&file, "sample\n").unwrap();
    f.start(&root);
    let modified = json!({"q":"git:modified","kind":"file","in":root,"git":true});
    f.until(modified.clone(), |r| r["hits"][0]["git"] == "untracked");
    f.git(&repo, &["add", "src/sample.txt"]);
    f.until(json!({"q":"git:staged","kind":"file","in":root}), |r| r["hits"][0]["path"] == json!(file));
    f.git(&repo, &["rm", "--cached", "-q", "src/sample.txt"]);
    f.until(modified, |r| r["hits"][0]["git"] == "untracked");
}

#[test]
fn moving_an_enclosing_git_dir_preserves_index_updates() {
    let mut f = Fixture::new("git-move");
    let repo = f.repo();
    let root = repo.join("src");
    let file = root.join("sample.txt");
    std::fs::write(&file, "movinggitneedle\n").unwrap();
    std::fs::write(root.join("keep.txt"), "movinggitneedle\n").unwrap();
    f.start(&root);
    let modified = json!({"q":"sample git:modified","kind":"file","in":root,"git":true});
    let grep = json!({"op":"grep","pattern":"movinggitneedle"});
    f.until(grep.clone(), |r| r["source"] == "index" && r["files"].as_array().unwrap().len() == 2);
    f.until(modified.clone(), |r| r["hits"][0]["git"] == "untracked");
    f.git(&repo, &["init", "-q", "--separate-git-dir=../metadata"]);
    // Wait for the daemon to observe the new marker before changing only the index.
    let exclude = f.home.join("metadata/info/exclude");
    std::fs::write(&exclude, "src/sample.txt\n").unwrap();
    f.until(grep, |r| r["source"] == "index" && r["files"].as_array().unwrap().len() == 1);
    f.git(&repo, &["add", "-f", "src/sample.txt"]);
    f.until(json!({"q":"git:staged","kind":"file","in":root}), |r| r["hits"][0]["path"] == json!(file));
    f.git(&repo, &["rm", "--cached", "-q", "src/sample.txt"]);
    f.until(modified, |r| r["hits"] == json!([]));
}

#[test]
fn moved_git_index_outside_home_refreshes_without_content_indexing() {
    let mut f = Fixture::new("git-external");
    let project = Fixture::new("git-project");
    let repo = project.repo();
    let root = repo.join("src");
    let file = root.join("sample.txt");
    std::fs::write(&file, "external\n").unwrap();
    f.start(&root);
    let modified = json!({"q":"git:modified","kind":"file","in":root,"git":true});
    f.until(modified.clone(), |r| r["hits"][0]["git"] == "untracked");
    project.git(&repo, &["init", "-q", "--separate-git-dir=../metadata"]);
    project.git(&repo, &["add", "src/sample.txt"]);
    f.until(json!({"q":"git:staged","kind":"file","in":root}), |r| r["hits"][0]["path"] == json!(file));
    project.git(&repo, &["rm", "--cached", "-q", "src/sample.txt"]);
    f.until(modified, |r| r["hits"][0]["git"] == "untracked");
}

#[test]
fn large_size_filters_disambiguate_the_boundary_bucket() {
    let mut f = Fixture::new("sizes");
    let root = f.home.join("root");
    std::fs::create_dir(&root).unwrap();
    for (name, extra) in [("lower.bin", 0), ("upper.bin", 1)] {
        std::fs::File::create(root.join(name)).unwrap().set_len((1 << 31) + extra).unwrap();
    }
    f.start(&root);
    f.until(json!({"op":"status"}), |_| true);
    for (filter, expected) in [(">2147483648b", "upper.bin"), ("2147483649..2147483649", "upper.bin"), ("<2147483649b", "lower.bin")] {
        for limit in [10, 1] {
            let r = f.until(json!({"q":format!("ext:bin size:{filter}"),"limit":limit}), |_| true);
            assert_eq!(r["hits"].as_array().unwrap().len(), 1, "{r}");
            assert_eq!(r["hits"][0]["path"], json!(root.join(expected)));
            assert_eq!(r["hits"][0]["size"], std::fs::metadata(root.join(expected)).unwrap().len());
        }
    }
}

#[test]
fn invalid_root_fails_instead_of_launching_a_daemon() {
    let mut f = Fixture::new("invalid");
    let missing = f.home.join("missing");
    f.start(&missing);
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = f.child.as_mut().unwrap().try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "a missing root must fail at startup");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(1));
    assert!(!missing.exists());
    let data = fsearch::default_dir(f.home.to_str().unwrap());
    assert!(!data.join("fsearch.sock").exists() && !data.join("index.bin").exists());
}

#[test]
fn app_searches_only_its_fixture_across_live_updates_and_restarts() {
    let mut f = Fixture::new("app");
    let (root, other) = (f.home.join("root"), f.home.join("other"));
    std::fs::create_dir_all(root.join("proj")).unwrap();
    std::fs::create_dir(&other).unwrap();
    let inside = root.join("proj/heronfile.txt");
    let outside = other.join("heronfile.txt");
    std::fs::write(&inside, "one\n  a heron needle  \n").unwrap();
    std::fs::write(&outside, "heron needle\n").unwrap();
    let data = fsearch::default_dir(f.home.to_str().unwrap());
    std::fs::create_dir_all(&data).unwrap();
    let prior = format!("1\t{}\t{}\n", fsearch::query::now_secs(), outside.display());
    std::fs::write(data.join("frecency"), &prior).unwrap();
    f.start(&root);
    f.until(json!({"op":"status"}), |r| r["entries"].as_u64().is_some_and(|n| n > 0));
    assert_eq!(f.until(json!({"op":"recent"}), |_| true)["hits"], json!([]));
    let opened = f.until(json!({"op":"open", "paths":[inside, outside]}), |_| true);
    assert_eq!(opened["scores"], json!([1.0, 0.0]));
    let opened =
        f.until(json!({"op":"open", "cwd":"root/proj", "paths":["heronfile.txt", "../../other/heronfile.txt", "../../missing.txt"]}), |_| true);
    assert_eq!(opened["scores"], json!([1.0, 0.0, 0.0]));
    assert_eq!(f.until(json!({"op":"recent"}), |_| true)["hits"][0]["path"], inside.to_str().unwrap());
    let names = f.until(json!({"q":"heronfile"}), |_| true);
    assert_eq!(names["hits"].as_array().unwrap().len(), 1);
    assert_eq!(names["hits"][0]["path"], inside.to_str().unwrap());
    let grep = f.until(json!({"op":"grep", "pattern":"heron needle"}), |r| r["files"][0].is_object());
    assert_eq!(grep["files"].as_array().unwrap().len(), 1);
    assert_eq!(grep["files"][0]["matches"][0]["line"], 2);
    let direct = |file: &Path| f.request(&json!({"op":"grep", "pattern":"heron needle", "file":file})).unwrap();
    assert_eq!(direct(&inside)["files"][0]["matches"][0]["line"], 2);
    assert_eq!(direct(&outside)["ok"], false);
    let relative = f.request(&json!({"op":"grep", "pattern":"heron needle", "cwd":"root/proj", "file":"heronfile.txt"})).unwrap();
    assert_eq!(relative["files"][0]["path"], inside.to_str().unwrap());
    let link = root.join("other-link");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    assert_eq!(direct(&link)["ok"], false);
    std::fs::rename(&inside, root.join("proj/egret.txt")).unwrap();
    f.until(json!({"q":"egret"}), |r| r["hits"][0].is_object());
    f.until(json!({"q":"heronfile"}), |r| r["hits"] == json!([]));
    f.start(&other);
    let names = f.until(json!({"q":"heronfile"}), |_| true);
    assert_eq!(names["hits"][0]["path"], outside.to_str().unwrap());
    assert_eq!(f.until(json!({"q":"egret"}), |_| true)["hits"], json!([]));
    f.start(&root);
    f.until(json!({"q":"egret"}), |r| r["hits"][0].is_object());
    f.until(json!({"q":"heronfile"}), |r| r["hits"] == json!([]));
    assert_eq!(std::fs::read_to_string(data.join("frecency")).unwrap(), prior);
}
