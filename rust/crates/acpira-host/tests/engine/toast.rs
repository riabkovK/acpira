//! Toast routing over a live engine: a reminder reaches every connected window, not only the one whose page asked

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::fake_or_skip;
use crate::support::until;

/// One window on the engine's socket: its write half and everything its reader task has heard
struct Wire {
  write: tokio::net::unix::OwnedWriteHalf,
  heard: Arc<Mutex<Vec<Value>>>,
}

impl Wire {
  async fn send(&mut self, m: &Value) {
    self.write.write_all(format!("{m}\n").as_bytes()).await.unwrap();
  }

  /// The first view message a session of this window produced: its id
  fn session_id(&self) -> Option<String> {
    self.heard.lock().unwrap().iter().find_map(|m| {
      m.pointer("/message/session")
        .filter(|s| s["status"] == "ready")
        .and_then(|s| s["id"].as_str())
        .map(str::to_owned)
    })
  }

  fn heard_toast(&self, marker: &str) -> bool {
    self.heard.lock().unwrap().iter().any(|m| {
      m["type"] == "platformRequest"
        && m.pointer("/request/method").and_then(Value::as_str) == Some("toast")
        && m.pointer("/request/text").and_then(Value::as_str).is_some_and(|t| t.contains(marker))
    })
  }
}

async fn connect(socket: &std::path::Path, view: &str, hello: &Value) -> Wire {
  let stream = UnixStream::connect(socket).await.unwrap();
  let (read, mut write) = stream.into_split();
  for m in [
    hello.clone(),
    json!({ "type": "attachView", "viewId": view, "host": "sidebar" }),
    json!({ "type": "webviewMessage", "viewId": view, "message": { "type": "ready" } }),
  ] {
    write.write_all(format!("{m}\n").as_bytes()).await.unwrap();
  }
  let heard = Arc::new(Mutex::new(Vec::new()));
  let sink = heard.clone();
  let mut lines = BufReader::new(read).lines();
  tokio::spawn(async move {
    while let Ok(Some(line)) = lines.next_line().await {
      if let Ok(m) = serde_json::from_str::<Value>(&line) {
        sink.lock().unwrap().push(m);
      }
    }
  });
  Wire { write, heard }
}

/// A toast the engine raises while one window's page asked for it lands on every connected window: a reminder must find
/// the user wherever their focus is, so window B — which neither asked nor holds the request's origin — hears it too
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_toast_reaches_every_connected_window_not_only_the_one_whose_page_asked() {
  let fake = fake_or_skip!();
  let dir = tempfile::Builder::new().prefix("tt").tempdir_in("/tmp").unwrap();
  let root = dir.path().join("h");
  let socket = dir.path().join("e.sock");
  let log = dir.path().join("engine.log");
  let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_acpira"))
    .args(["serve", "--socket"])
    .arg(&socket)
    .arg("--home")
    .arg(&root)
    .args(["--idle-grace", "60"])
    .env("HOME", dir.path())
    .env("ACPIRA_HOME", &root)
    .env("ACPIRA_CATALOG_REFRESH", "0")
    .env("ACPIRA_LOGIN_PATH", "0")
    .stderr(std::fs::File::create(&log).unwrap())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
  until(|| socket.exists(), 10_000).await;

  let hello = |name: &str| {
    json!({ "type": "hello", "requestId": "h", "protocolVersion": acpira_shared::sidecar::SIDECAR_PROTOCOL_VERSION,
      "client": { "name": name, "capabilities": ["toast"] }, "env": { "cwd": dir.path() },
      "settings": { "defaultAgent": "fake", "agents": fake.setting(json!({})) } })
  };
  let mut a = connect(&socket, "a", &hello("toast-a")).await;
  let b = connect(&socket, "b", &hello("toast-b")).await;

  // A session on window A: openFile resolves a path against it
  a.send(&json!({ "type": "webviewMessage", "viewId": "a", "message": { "type": "newSession", "agent": "fake" } })).await;
  let id = {
    let t0 = Instant::now();
    loop {
      if let Some(id) = a.session_id() {
        break id;
      }
      assert!(t0.elapsed() < Duration::from_secs(20), "no session came up on window A");
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  };

  // A missing file in that session raises an error toast from window A's page
  let missing = dir.path().join("no-such-file");
  a.send(&json!({ "type": "webviewMessage", "viewId": "a", "message": { "type": "openFile", "sessionId": id, "path": missing } })).await;

  let t0 = Instant::now();
  while !(a.heard_toast("no-such-file") && b.heard_toast("no-such-file")) {
    assert!(
      t0.elapsed() < Duration::from_secs(15),
      "the toast reached A: {}, B: {}; engine log tail: {}",
      a.heard_toast("no-such-file"),
      b.heard_toast("no-such-file"),
      std::fs::read_to_string(&log).unwrap_or_default().lines().rev().take(5).collect::<Vec<_>>().join(" | ")
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
  }

  // SAFETY: kill has no memory effects; SIGTERM runs the engine's normal teardown
  unsafe {
    libc::kill(child.id().unwrap() as i32, libc::SIGTERM);
  }
  let status = tokio::time::timeout(Duration::from_secs(10), child.wait()).await.unwrap().unwrap();
  assert!(status.success(), "{}", std::fs::read_to_string(&log).unwrap_or_default());
}
