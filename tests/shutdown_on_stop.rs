//! Stopping a ready server asks it to shut down first, and a server that does not answer is still stopped: a fake server for Node records the
//! `shutdown` request in a file.

use std::path::Path;
use std::time::Duration;

use lsp_bridge::{LspBridge, LspServerConfig};

/// Speaks just enough LSP over stdio: it answers `initialize`, notes `shutdown` in the file named by its first argument before it
/// answers (a second argument `mute` leaves it unanswered), and ends on `exit`.
const FAKE_SERVER: &str = r#"
const fs = require('fs');
const marker = process.argv[2];
const mute = process.argv[3] === 'mute';
let buf = Buffer.alloc(0);
function send(msg) {
  const body = Buffer.from(JSON.stringify(msg));
  process.stdout.write(`Content-Length: ${body.length}\r\n\r\n`);
  process.stdout.write(body);
}
function handle(m) {
  if (m.method === 'initialize') {
    send({ jsonrpc: '2.0', id: m.id, result: { capabilities: {} } });
  } else if (m.method === 'shutdown') {
    fs.appendFileSync(marker, 'shutdown\n');
    if (!mute) send({ jsonrpc: '2.0', id: m.id, result: null });
  } else if (m.method === 'exit') {
    process.exit(0);
  } else if (m.id !== undefined && m.method) {
    send({ jsonrpc: '2.0', id: m.id, result: null });
  }
}
process.stdin.on('data', (chunk) => {
  buf = Buffer.concat([buf, chunk]);
  for (;;) {
    const end = buf.indexOf('\r\n\r\n');
    if (end < 0) return;
    const head = buf.slice(0, end).toString();
    const m = /Content-Length: *(\d+)/i.exec(head);
    const len = m ? parseInt(m[1], 10) : 0;
    if (buf.length < end + 4 + len) return;
    const body = buf.slice(end + 4, end + 4 + len).toString();
    buf = buf.slice(end + 4 + len);
    handle(JSON.parse(body));
  }
});
"#;

fn config(dir: &Path, marker: &Path, mute: bool) -> LspServerConfig {
    let script = dir.join("fake-server.js");
    std::fs::write(&script, FAKE_SERVER).unwrap();
    LspServerConfig::new()
        .command("node")
        .args(
            [
                script.to_string_lossy().into_owned(),
                marker.to_string_lossy().into_owned(),
            ]
            .into_iter()
            .chain(mute.then(|| "mute".to_owned())),
        )
        .startup_timeout(Duration::from_secs(60))
        .request_timeout(Duration::from_secs(60))
        .root_path(dir)
        .workspace_folder(dir)
}

#[tokio::test]
async fn stopping_a_ready_server_asks_it_to_shut_down() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");
    let mut bridge = LspBridge::new();
    bridge
        .register_server("fake".to_owned(), config(dir.path(), &marker, false))
        .await
        .unwrap();
    bridge.start_server("fake").await.unwrap();
    assert!(
        !marker.exists(),
        "no shutdown is asked while the server runs"
    );
    bridge.stop_server("fake").await.unwrap();
    let seen = std::fs::read_to_string(&marker).unwrap_or_default();
    assert_eq!(
        seen, "shutdown\n",
        "the server was asked to shut down once, before stop returned"
    );
}

#[tokio::test]
async fn a_server_that_does_not_answer_is_still_stopped_within_a_bounded_wait() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");
    let mut bridge = LspBridge::new();
    bridge
        .register_server("mute".to_owned(), config(dir.path(), &marker, true))
        .await
        .unwrap();
    bridge.start_server("mute").await.unwrap();
    let started = std::time::Instant::now();
    bridge.stop_server("mute").await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "stop does not wait for an answer for long"
    );
    let seen = std::fs::read_to_string(&marker).unwrap_or_default();
    assert_eq!(seen, "shutdown\n", "the request was sent");
}
