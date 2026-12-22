//! Applications must be able to handle server notifications themselves: Volar-based servers
//! (e.g. `@vue/language-server` 3.x) proxy tsserver commands as `tsserver/request`
//! notifications and block all further work until a `tsserver/response` notification comes
//! back. The bridge forwards every notification to the channel set up via
//! `LspServer::with_notification_channel`, so the application can complete such round-trips
//! without the bridge knowing their private protocol.

use std::path::Path;
use std::time::Duration;

use lsp_bridge::{LspNotification, LspServer, LspServerConfig};
use serde_json::json;
use tokio::sync::mpsc;

/// Speaks just enough LSP over stdio to reproduce the Volar deadlock: it answers `initialize`,
/// then on `initialized` sends a `tsserver/request` notification (flat `[id, command, args]`
/// params, as verified against @vue/language-server 3.4.x) plus a diagnostics notification, and
/// blocks every further request until the tsserver round-trip completed. It records the raw
/// `tsserver/response` params it received, and that it answered a `documentSymbol` request, in
/// the file named by its first argument.
const FAKE_SERVER: &str = r#"
const fs = require('fs');
const marker = process.argv[2];
let buf = Buffer.alloc(0);
let answered = false;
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
    } else if (m.method === 'shutdown' || answered) {
      answer(m);
    } else {
      blocked.push(m); // Volar blocks all work until the tsserver round-trip completed
    }
  } else if (m.method !== undefined) {
    // notification from the client
    if (m.method === 'initialized') {
      send({
        jsonrpc: '2.0',
        method: 'tsserver/request',
        params: [1, '_vue:projectInfo', { file: '/workspace/App.vue', needFileNameList: false }],
      });
      send({
        jsonrpc: '2.0',
        method: 'textDocument/publishDiagnostics',
        params: { uri: 'file:///workspace/App.vue', diagnostics: [] },
      });
    } else if (m.method === 'tsserver/response') {
      // The real server destructures the params as `[id, res]` and only resolves the
      // round-trip for a matching flat `[id, result]`; record the raw params for assertion.
      const params = m.params;
      fs.appendFileSync(marker, JSON.stringify(params) + '\n');
      if (Array.isArray(params) && params[0] === 1) {
        answered = true;
        for (const queued of blocked.splice(0)) answer(queued);
      }
    } else if (m.method === 'exit') {
      process.exit(0);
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

#[tokio::test]
async fn volar_style_tsserver_round_trip_completes_through_the_channel() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");
    // Bounded queue, as the public API requires: the application drains it promptly
    // here, so nothing is dropped.
    let (notifications_tx, mut notifications_rx) = mpsc::channel::<LspNotification>(64);

    let mut server = LspServer::new("volar-like", config(dir.path(), &marker))
        .with_notification_channel(notifications_tx);
    server.start().await.unwrap();

    // The application receives the server's `tsserver/request` notification through the
    // channel; the bridge itself cannot answer it.
    let request = loop {
        let notification = tokio::time::timeout(Duration::from_secs(30), notifications_rx.recv())
            .await
            .expect("the server's tsserver/request arrived")
            .expect("the notification channel is open");
        if notification.method == "tsserver/request" {
            break notification;
        }
    };

    // Wire format verified against @vue/language-server 3.4.x: flat `[id, command, args]`.
    let params = request.params.expect("tsserver/request params");
    assert_eq!(
        params.get(0),
        Some(&json!(1)),
        "the request id is the first element"
    );
    assert_eq!(params.get(1), Some(&json!("_vue:projectInfo")));

    // Complete the round-trip the way a client without a tsserver does: reply with
    // `[id, null]`, which keeps the server on its tsconfig-less language service.
    let id = params.get(0).cloned().expect("the request id");
    server
        .notify("tsserver/response".to_string(), Some(json!([id, null])))
        .await
        .unwrap();

    // The server only answers `documentSymbol` once the round-trip completed, so a completed
    // request proves the application's reply reached it and did not deadlock.
    let symbols = tokio::time::timeout(
        Duration::from_secs(30),
        server.request(
            "textDocument/documentSymbol".to_string(),
            Some(json!({ "textDocument": { "uri": "file:///workspace/App.vue" } })),
        ),
    )
    .await
    .expect("the server answered its blocked request instead of deadlocking")
    .expect("the request succeeded");
    assert_eq!(symbols, json!([]));

    let recorded = std::fs::read_to_string(&marker).unwrap();
    let lines: Vec<&str> = recorded.lines().collect();
    assert_eq!(
        lines,
        vec!["[1,null]", "symbols"],
        "the server received the flat `[id, result]` reply it destructures"
    );

    server.stop().await.unwrap();
}

#[tokio::test]
async fn every_notification_reaches_the_channel_including_handled_ones() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("marker.txt");
    let (notifications_tx, mut notifications_rx) = mpsc::channel::<LspNotification>(64);

    let mut server = LspServer::new("notifying", config(dir.path(), &marker))
        .with_notification_channel(notifications_tx);
    server.start().await.unwrap();

    let mut methods = Vec::new();
    for _ in 0..2 {
        let notification = tokio::time::timeout(Duration::from_secs(30), notifications_rx.recv())
            .await
            .expect("the server's notifications arrived")
            .expect("the notification channel is open");
        methods.push(notification.method);
    }

    assert!(methods.contains(&"tsserver/request".to_string()));
    assert!(
        methods.contains(&"textDocument/publishDiagnostics".to_string()),
        "notifications the bridge handles itself are forwarded as well"
    );

    server.stop().await.unwrap();
}
