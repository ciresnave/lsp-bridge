//! Every request a server sends is answered: a fake server for Node sends requests right after `initialized` and records
//! each reply it receives in a file.

use std::path::Path;
use std::time::{Duration, Instant};

use lsp_bridge::{LspBridge, LspServerConfig};

/// Speaks just enough LSP over stdio. After `initialized` it sends five requests (ids 101 to 105) and appends the reply to
/// each, as `<id> <json of result or error>`, to the file named by its first argument.
const FAKE_SERVER: &str = r#"
const fs = require('fs');
const marker = process.argv[2];
let buf = Buffer.alloc(0);
function send(msg) {
  const body = Buffer.from(JSON.stringify(msg));
  process.stdout.write(`Content-Length: ${body.length}\r\n\r\n`);
  process.stdout.write(body);
}
const asks = [
  [101, 'workspace/configuration', { items: [] }],
  [102, 'workspace/configuration', { items: [{ section: 'one' }] }],
  [103, 'workspace/configuration', { items: [{ section: 'one' }, { section: 'two' }, { section: 'three' }] }],
  [104, 'custom/unknown', {}],
  [105, 'window/showMessageRequest', { type: 3, message: 'hello', actions: [{ title: 'ok' }] }],
];
function handle(m) {
  if (m.method === 'initialize') {
    send({ jsonrpc: '2.0', id: m.id, result: { capabilities: {} } });
  } else if (m.method === 'initialized') {
    for (const [id, method, params] of asks) send({ jsonrpc: '2.0', id, method, params });
  } else if (m.method === 'shutdown') {
    send({ jsonrpc: '2.0', id: m.id, result: null });
  } else if (m.method === 'exit') {
    process.exit(0);
  } else if (m.id !== undefined && !m.method) {
    const answered = m.error ? { error: m.error.code } : { result: m.result };
    fs.appendFileSync(marker, `${m.id} ${JSON.stringify(answered)}\n`);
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

fn config(dir: &Path, marker: &Path) -> LspServerConfig {
    let script = dir.join("fake-server.js");
    std::fs::write(&script, FAKE_SERVER).unwrap();
    LspServerConfig::new()
        .command("node")
        .args([
            script.to_string_lossy().into_owned(),
            marker.to_string_lossy().into_owned(),
        ])
        .startup_timeout(Duration::from_secs(60))
        .request_timeout(Duration::from_secs(60))
        .root_path(dir)
        .workspace_folder(dir)
        .workspace_configuration("two", serde_json::json!({ "level": 2 }))
}

async fn replies_seen(marker: &Path, wanted: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let text = std::fs::read_to_string(marker).unwrap_or_default();
        let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
        if lines.len() >= wanted || Instant::now() > deadline {
            lines.sort();
            return lines;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn every_server_request_is_answered() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("replies.txt");
    let mut bridge = LspBridge::new();
    bridge
        .register_server("fake".to_owned(), config(dir.path(), &marker))
        .await
        .unwrap();
    bridge.start_server("fake").await.unwrap();
    let lines = replies_seen(&marker, 5).await;
    bridge.stop_server("fake").await.unwrap();
    assert_eq!(
        lines,
        vec![
            r#"101 {"result":[]}"#.to_owned(),
            r#"102 {"result":[null]}"#.to_owned(),
            r#"103 {"result":[null,{"level":2},null]}"#.to_owned(),
            r#"104 {"error":-32601}"#.to_owned(),
            r#"105 {"result":null}"#.to_owned(),
        ]
    );
}
