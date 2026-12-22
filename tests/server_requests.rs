//! Servers that block until their `workspace/configuration` request is answered (taplo-style)
//! must not deadlock the bridge: every server request gets a response, and configured values
//! can be provided via `LspServer::with_workspace_configuration`.

use std::path::Path;
use std::time::Duration;

use lsp_bridge::{LspServer, LspServerConfig};
use serde_json::json;

/// Speaks just enough LSP over stdio to reproduce the taplo deadlock: it answers `initialize`,
/// then on `initialized` sends a `workspace/configuration` request and blocks every further
/// request until that request is answered (taplo holds its state lock meanwhile). It records
/// the configuration answer it received, and that it answered a `documentSymbol` request, in
/// the file named by its first argument.
const FAKE_SERVER: &str = r#"
const fs = require('fs');
const marker = process.argv[2];
let buf = Buffer.alloc(0);
let configAnswered = false;
const blocked = [];

function send(msg) {
  const body = Buffer.from(JSON.stringify(msg));
  process.stdout.write(`Content-Length: ${body.length}\r\n\r\n`);
  process.stdout.write(body);
}

function answer(m) {
  if (m.method === 'shutdown') {
    send({ jsonrpc: '2.0', id: m.id, result: null });
  } else if (m.method === 'textDocument/documentSymbol') {
    fs.appendFileSync(marker, 'symbols\n');
    send({ jsonrpc: '2.0', id: m.id, result: [] });
  } else {
    send({ jsonrpc: '2.0', id: m.id, result: null });
  }
}

function handle(m) {
  if (m.method !== undefined && m.id !== undefined) {
    // request from the client
    if (m.method === 'initialize') {
      send({ jsonrpc: '2.0', id: m.id, result: { capabilities: {} } });
    } else if (!configAnswered) {
      blocked.push(m); // taplo blocks all work until the configuration is answered
    } else {
      answer(m);
    }
  } else if (m.method !== undefined) {
    // notification from the client
    if (m.method === 'initialized') {
      send({
        jsonrpc: '2.0',
        id: 999,
        method: 'workspace/configuration',
        params: { items: [{ section: 'taplo' }, {}] },
      });
    } else if (m.method === 'exit') {
      process.exit(0);
    }
  } else if (m.id !== undefined) {
    // response from the client
    if (m.id === 999) {
      configAnswered = true;
      fs.appendFileSync(marker, JSON.stringify(m.result === undefined ? null : m.result) + '\n');
      for (const queued of blocked.splice(0)) answer(queued);
    }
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
}

/// The server only answers `documentSymbol` once its `workspace/configuration` request has
/// been answered, so a completed request proves the bridge replied and did not deadlock.
async fn request_document_symbols(server: &LspServer) -> serde_json::Value {
    tokio::time::timeout(
        Duration::from_secs(30),
        server.request(
            "textDocument/documentSymbol".to_string(),
            Some(json!({ "textDocument": { "uri": "file:///workspace/Cargo.toml" } })),
        ),
    )
    .await
    .expect("the server answered its blocked request instead of deadlocking")
    .expect("the request succeeded")
}

#[tokio::test]
async fn blocking_server_gets_one_answer_per_configuration_item_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");

    let mut server = LspServer::new("blocking", config(dir.path(), &marker));
    server.start().await.unwrap();

    let symbols = request_document_symbols(&server).await;
    assert_eq!(symbols, json!([]));

    let recorded = std::fs::read_to_string(&marker).unwrap();
    let lines: Vec<&str> = recorded.lines().collect();
    assert_eq!(
        lines.first().copied(),
        Some("[null,{}]"),
        "the server received one answer per requested item: null for the unconfigured \
         section, the empty whole configuration for the item that names no section"
    );
    assert_eq!(lines.get(1).copied(), Some("symbols"));

    server.stop().await.unwrap();
}

#[tokio::test]
async fn configured_workspace_configuration_values_are_returned() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");

    let mut server = LspServer::new("blocking-configured", config(dir.path(), &marker))
        .with_workspace_configuration("taplo", json!({ "format": { "entry": "auto" } }))
        .unwrap();
    server.start().await.unwrap();

    let symbols = request_document_symbols(&server).await;
    assert_eq!(symbols, json!([]));

    let recorded = std::fs::read_to_string(&marker).unwrap();
    let lines: Vec<&str> = recorded.lines().collect();
    let answer: serde_json::Value = serde_json::from_str(lines.first().copied().unwrap())
        .expect("the recorded answer is valid JSON");
    assert_eq!(
        answer,
        json!([
            { "format": { "entry": "auto" } },
            { "taplo": { "format": { "entry": "auto" } } }
        ]),
        "the configured section is answered with its value, and the item that names no \
         section with the whole configuration"
    );

    server.stop().await.unwrap();
}
