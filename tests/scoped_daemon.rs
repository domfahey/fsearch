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

    fn start(&mut self, root: &Path) {
        self.stop();
        self.child = Some(
            Command::new(env!("CARGO_BIN_EXE_fsearch"))
                .arg("serve")
                .env("HOME", &self.home)
                .env("FSEARCH_ROOT", root)
                .env_remove("XPC_SERVICE_NAME")
                .spawn()
                .unwrap(),
        );
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            child.wait().unwrap();
        }
    }

    fn request(&self, request: &Value) -> Option<Value> {
        let socket = fsearch::default_dir(self.home.to_str().unwrap()).join("fsearch.sock");
        let mut stream = UnixStream::connect(&socket).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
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
