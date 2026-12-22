//! LSP server process management and communication.

use crate::config::WorkspaceConfiguration;
use crate::error::{LspError, Result};
use crate::protocol::{
    LspMessage, LspNotification, LspRequest, LspResponse, LspResponseError, RequestId, error_codes,
};
use dashmap::DashMap;
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info, warn};

/// Handle for managing an LSP server process and its communication.
///
/// `LspProcess` encapsulates the lifecycle of an external Language Server Protocol
/// process, handling stdin/stdout communication, message serialization/deserialization,
/// and process monitoring. It's responsible for the low-level communication with
/// the language server executable.
///
/// # Communication Channels
///
/// The process uses two primary communication channels:
/// - stdin: For sending messages to the LSP server
/// - stdout: For receiving messages from the LSP server
///
/// # Answering server requests
///
/// A language server may send requests to the client (for example `workspace/configuration`,
/// which taplo sends right after initialization and waits for). Every such request is answered
/// so that servers which block until they get their answer do not deadlock: acknowledgement-only
/// requests (`window/workDoneProgress/create` and the refresh family) receive `null`, unknown
/// methods receive `MethodNotFound`, and `client/registerCapability` / `client/unregisterCapability`
/// are rejected because the bridge does not act on dynamically registered capabilities. Use
/// [`LspProcess::with_workspace_configuration`] to provide real values for
/// `workspace/configuration` requests.
///
/// # Forwarding server notifications
///
/// Every notification the server sends is also forwarded to the application's channel when one
/// is configured through [`LspProcess::with_notification_channel`], on top of the bridge's own
/// handling: servers may use notifications for round-trips that only the application can
/// complete — Volar-based servers, for example, proxy tsserver commands as `tsserver/request`
/// notifications and block all further work until a `tsserver/response` notification comes
/// back. The channel is bounded: once its queue is full, further notifications are dropped
/// (with a warning) instead of growing without limit, and the reader task is never blocked on
/// it, which would stall every other message including the answers servers wait for.
///
/// # Examples
///
/// Creating a new process and sending a message:
///
/// ```no_run
/// use lsp_bridge::process::LspProcess;
/// use lsp_bridge::{LspMessage, LspRequest, protocol::RequestId};
/// use dashmap::DashMap;
/// use tokio::process::Command;
/// use std::sync::Arc;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let mut cmd = Command::new("rust-analyzer");
///     let child = cmd.spawn()?;
///     
///     let pending_requests = Arc::new(DashMap::new());
///     let server_id = "rust-analyzer".to_string();
///     
///     // Create the process handler
///     let process = LspProcess::new(child, pending_requests, server_id)?;
///     
///     // Send an initialization message
///     let init_request = LspRequest::with_id(
///         RequestId::Number(1),
///         "initialize",
///         Some(serde_json::json!({})),
///     );
///     let init_message = LspMessage::Request(init_request);
///     process.send_message(init_message)?;
///     
///     Ok(())
/// }
/// ```
pub struct LspProcess {
    /// The server process. Taken by `Drop` so a reaper thread can own it and
    /// collect its exit status.
    process: Option<Child>,
    /// Channel for sending messages to the server
    message_tx: mpsc::UnboundedSender<LspMessage>,
    /// Task handles for cleanup
    _handles: Vec<tokio::task::JoinHandle<()>>,
}

impl LspProcess {
    /// Creates a new LSP process from a spawned child process.
    ///
    /// This function takes ownership of a spawned child process and sets up the
    /// communication channels needed for LSP message exchange. It creates two
    /// asynchronous tasks:
    ///
    /// 1. A writer task that sends messages to the server process
    /// 2. A reader task that reads and processes responses from the server
    ///
    /// # Arguments
    ///
    /// * `process` - The spawned child process for the LSP server
    /// * `pending_requests` - A thread-safe map to track pending requests and their response channels
    /// * `server_id` - A unique identifier for the server, used in logs and error messages
    ///
    /// # Returns
    ///
    /// A Result containing the new LspProcess instance or an error if process initialization failed
    ///
    /// # Errors
    ///
    /// This function will return an error if:
    /// - The child process stdin/stdout cannot be accessed
    /// - The communication channels cannot be established
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use lsp_bridge::process::LspProcess;
    /// use lsp_bridge::protocol::RequestId;
    /// use dashmap::DashMap;
    /// use serde_json::Value;
    /// use std::sync::Arc;
    /// use tokio::process::Command;
    /// use tokio::sync::oneshot;
    ///
    /// #[tokio::main]
    /// async fn main() -> lsp_bridge::Result<()> {
    ///     let mut cmd = Command::new("rust-analyzer");
    ///     let child = cmd.spawn().expect("Failed to spawn process");
    ///     
    ///     let pending_requests = Arc::new(DashMap::new());
    ///     let process = LspProcess::new(child, pending_requests, "rust".to_string())?;
    ///     
    ///     // Process is now ready for communication
    ///     Ok(())
    /// }
    /// ```
    pub fn new(
        process: Child,
        pending_requests: Arc<DashMap<RequestId, oneshot::Sender<Result<Value>>>>,
        server_id: String,
    ) -> Result<Self> {
        Self::with_workspace_configuration(
            process,
            pending_requests,
            server_id,
            WorkspaceConfiguration::default(),
        )
    }

    /// Creates a new LSP process from a spawned child process, with values to answer
    /// `workspace/configuration` requests.
    ///
    /// Behaves like [`LspProcess::new`], except that `workspace/configuration` requests are
    /// answered from `workspace_configuration`: every requested item is resolved by its
    /// `section` and `scopeUri` — the value scoped to the item wins, otherwise the
    /// section's unscoped value, otherwise `null`.
    ///
    /// Note: providing values at the process level does not advertise the
    /// `workspace.configuration` client capability — the process does not own the
    /// `initialize` parameters. Servers that gate their `workspace/configuration` request on
    /// that capability only ask when it is advertised; use
    /// [`LspServer`](crate::server::LspServer)'s configuration builders (which advertise it)
    /// or set the capability on the server config directly.
    ///
    /// # Arguments
    ///
    /// * `process` - The spawned child process for the LSP server
    /// * `pending_requests` - A thread-safe map to track pending requests and their response channels
    /// * `server_id` - A unique identifier for the server, used in logs and error messages
    /// * `workspace_configuration` - Values to answer `workspace/configuration` requests with
    ///
    /// # Returns
    ///
    /// A Result containing the new LspProcess instance or an error if process initialization failed
    ///
    /// # Errors
    ///
    /// This function will return an error if:
    /// - The child process stdin/stdout cannot be accessed
    /// - The communication channels cannot be established
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use lsp_bridge::config::WorkspaceConfiguration;
    /// use lsp_bridge::process::LspProcess;
    /// use dashmap::DashMap;
    /// use std::sync::Arc;
    /// use tokio::process::Command;
    ///
    /// # fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let child = Command::new("taplo")
    ///     .arg("lsp")
    ///     .stdin(std::process::Stdio::piped())
    ///     .stdout(std::process::Stdio::piped())
    ///     .spawn()?;
    ///
    /// let mut workspace_configuration = WorkspaceConfiguration::default();
    /// workspace_configuration.insert("taplo", serde_json::json!({}));
    ///
    /// let _process = LspProcess::with_workspace_configuration(
    ///     child,
    ///     Arc::new(DashMap::new()),
    ///     "taplo".to_string(),
    ///     workspace_configuration,
    /// )?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_workspace_configuration(
        process: Child,
        pending_requests: Arc<DashMap<RequestId, oneshot::Sender<Result<Value>>>>,
        server_id: String,
        workspace_configuration: WorkspaceConfiguration,
    ) -> Result<Self> {
        Self::with_notification_channel(
            process,
            pending_requests,
            server_id,
            workspace_configuration,
            None,
        )
    }

    /// Creates a new LSP process from a spawned child process, forwarding every notification
    /// the server sends to `notification_channel`.
    ///
    /// Behaves like [`LspProcess::with_workspace_configuration`], except that each incoming
    /// notification is also sent to `notification_channel` (the bridge's own handling of it is
    /// unaffected), so applications can complete round-trips the bridge cannot answer itself —
    /// such as the `tsserver/request` notifications Volar-based servers send.
    ///
    /// `notification_channel` must come from a bounded [`mpsc`] channel: once its queue is
    /// full, further notifications are dropped (with a warning) instead of growing without
    /// limit, and the reader task is never blocked on it. Pick a capacity that fits the
    /// application's burst profile.
    ///
    /// # Arguments
    ///
    /// * `process` - The spawned child process for the LSP server
    /// * `pending_requests` - A thread-safe map to track pending requests and their response channels
    /// * `server_id` - A unique identifier for the server, used in logs and error messages
    /// * `workspace_configuration` - Values to answer `workspace/configuration` requests with
    /// * `notification_channel` - Bounded channel to forward every incoming notification to, if any
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use lsp_bridge::config::WorkspaceConfiguration;
    /// use lsp_bridge::process::LspProcess;
    /// use lsp_bridge::LspNotification;
    /// use dashmap::DashMap;
    /// use std::sync::Arc;
    /// use tokio::process::Command;
    /// use tokio::sync::mpsc;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let child = Command::new("vue-language-server")
    ///     .stdin(std::process::Stdio::piped())
    ///     .stdout(std::process::Stdio::piped())
    ///     .spawn()?;
    ///
    /// // Bounded queue: notifications are dropped (with a warning) when it fills up.
    /// let (tx, mut rx) = mpsc::channel::<LspNotification>(64);
    ///
    /// let _process = LspProcess::with_notification_channel(
    ///     child,
    ///     Arc::new(DashMap::new()),
    ///     "vue".to_string(),
    ///     WorkspaceConfiguration::default(),
    ///     Some(tx),
    /// )?;
    ///
    /// while let Some(notification) = rx.recv().await {
    ///     // Handle server-private notifications, e.g. the `tsserver/request`
    ///     // notifications Volar-based servers send and wait a reply for.
    ///     let _ = notification.method;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_notification_channel(
        mut process: Child,
        pending_requests: Arc<DashMap<RequestId, oneshot::Sender<Result<Value>>>>,
        server_id: String,
        workspace_configuration: WorkspaceConfiguration,
        notification_channel: Option<mpsc::Sender<LspNotification>>,
    ) -> Result<Self> {
        let stdin = process
            .stdin
            .take()
            .ok_or_else(|| LspError::communication("Process stdin not available"))?;

        let stdout = process
            .stdout
            .take()
            .ok_or_else(|| LspError::communication("Process stdout not available"))?;

        let (message_tx, message_rx) = mpsc::unbounded_channel();

        // Start communication tasks
        let writer_handle = Self::start_writer_task(stdin, message_rx, server_id.clone());
        let reader_handle = Self::start_reader_task(
            stdout,
            pending_requests,
            server_id,
            message_tx.clone(),
            workspace_configuration,
            notification_channel,
        );

        let handles = vec![writer_handle, reader_handle];

        Ok(Self {
            process: Some(process),
            message_tx,
            _handles: handles,
        })
    }

    /// Sends a message to the LSP server.
    ///
    /// This method sends an LSP message to the server process through the message channel.
    /// The actual writing to the process stdin is handled by a dedicated writer task.
    ///
    /// # Arguments
    ///
    /// * `message` - The LSP message to send to the server
    ///
    /// # Returns
    ///
    /// A Result indicating success or a communication error
    ///
    /// # Errors
    ///
    /// This function will return an error if the message channel has been closed,
    /// which typically means the process has terminated.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use lsp_bridge::process::LspProcess;
    /// # use lsp_bridge::{LspMessage, LspRequest, protocol::RequestId};
    /// # use serde_json::json;
    /// # async fn example(process: LspProcess) -> lsp_bridge::Result<()> {
    /// // Create an initialize request
    /// let initialize_request = LspRequest::with_id(
    ///     RequestId::Number(1),
    ///     "initialize",
    ///     Some(json!({
    ///         "capabilities": {
    ///             "textDocument": {
    ///                 "completion": { "dynamicRegistration": true }
    ///             }
    ///         }
    ///     })),
    /// );
    /// let initialize = LspMessage::Request(initialize_request);
    ///
    /// // Send the message
    /// process.send_message(initialize)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn send_message(&self, message: LspMessage) -> Result<()> {
        self.message_tx
            .send(message)
            .map_err(|_| LspError::communication("Failed to send message to process").into())
    }

    /// Forcibly terminates the LSP server process.
    ///
    /// This method sends a kill signal to the LSP server process. It should
    /// be used as a last resort when the server does not respond to the
    /// standard shutdown request.
    ///
    /// # Returns
    ///
    /// A Result indicating success or an error with details
    ///
    /// # Errors
    ///
    /// This function will return an error if the operating system fails to
    /// kill the process. This might happen if the process has already exited
    /// or if the current user lacks permissions.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use lsp_bridge::process::LspProcess;
    /// # async fn example(mut process: LspProcess) -> lsp_bridge::Result<()> {
    /// // Attempt graceful shutdown first (not shown)
    /// // ...
    ///
    /// // If that fails, forcibly kill the process
    /// process.kill().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn kill(&mut self) -> Result<()> {
        let child = self
            .process
            .as_mut()
            .ok_or_else(|| LspError::communication("Process handle is no longer available"))?;

        child
            .kill()
            .await
            .map_err(|e| LspError::communication(format!("Failed to kill process: {e}")).into())
    }

    /// Waits for the process to exit and returns its exit status.
    ///
    /// This method is useful for monitoring the LSP server process and detecting
    /// when it has terminated, either normally or due to a crash.
    ///
    /// # Returns
    ///
    /// A Result containing the exit status or an error
    ///
    /// # Errors
    ///
    /// This function will return an error if there's a problem waiting for the
    /// process, such as if the process was not started correctly.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use lsp_bridge::process::LspProcess;
    /// # async fn example(mut process: LspProcess) -> lsp_bridge::Result<()> {
    /// // Wait for the process to exit
    /// let status = process.wait().await?;
    ///
    /// println!("Process exited with status: {}", status);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn wait(&mut self) -> Result<std::process::ExitStatus> {
        let child = self
            .process
            .as_mut()
            .ok_or_else(|| LspError::communication("Process handle is no longer available"))?;

        child
            .wait()
            .await
            .map_err(|e| LspError::communication(format!("Failed to wait for process: {e}")).into())
    }

    /// Check if the process is still running.
    pub fn is_running(&mut self) -> bool {
        match self.process.as_mut() {
            Some(child) => match child.try_wait() {
                Ok(None) => true,     // Still running
                Ok(Some(_)) => false, // Exited
                Err(_) => false,      // Error, assume not running
            },
            None => false,
        }
    }

    /// Start the writer task for outgoing messages.
    fn start_writer_task(
        stdin: ChildStdin,
        mut message_rx: mpsc::UnboundedReceiver<LspMessage>,
        server_id: String,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut writer = BufWriter::new(stdin);

            while let Some(message) = message_rx.recv().await {
                if let Err(e) = Self::send_message_internal(&mut writer, &message).await {
                    error!("Failed to send message for server {}: {}", server_id, e);
                    break;
                }
            }

            debug!("Writer task completed for server {}", server_id);
        })
    }

    /// Start the reader task for incoming messages.
    fn start_reader_task(
        stdout: ChildStdout,
        pending_requests: Arc<DashMap<RequestId, oneshot::Sender<Result<Value>>>>,
        server_id: String,
        outgoing: mpsc::UnboundedSender<LspMessage>,
        workspace_configuration: WorkspaceConfiguration,
        notification_channel: Option<mpsc::Sender<LspNotification>>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);

            loop {
                match Self::read_message_internal(&mut reader).await {
                    Ok(content) => {
                        if let Err(e) = Self::handle_incoming_message(
                            &content,
                            &pending_requests,
                            &outgoing,
                            &workspace_configuration,
                            notification_channel.as_ref(),
                        )
                        .await
                        {
                            error!(
                                "Failed to handle incoming message for server {}: {}",
                                server_id, e
                            );
                        }
                    }
                    Err(e) => {
                        error!("Failed to read message for server {}: {}", server_id, e);
                        break;
                    }
                }
            }

            debug!("Reader task completed for server {}", server_id);
        })
    }

    /// Send an LSP message to the server process.
    async fn send_message_internal<W>(writer: &mut BufWriter<W>, message: &LspMessage) -> Result<()>
    where
        W: AsyncWriteExt + Unpin,
    {
        let json = serde_json::to_string(message)
            .map_err(|e| LspError::protocol(format!("Failed to serialize message: {e}")))?;
        let content_length = json.len();

        // Write LSP headers
        let header = format!("Content-Length: {content_length}\r\n\r\n");
        writer
            .write_all(header.as_bytes())
            .await
            .map_err(|e| LspError::communication(format!("Failed to write header: {e}")))?;
        writer
            .write_all(json.as_bytes())
            .await
            .map_err(|e| LspError::communication(format!("Failed to write content: {e}")))?;
        writer
            .flush()
            .await
            .map_err(|e| LspError::communication(format!("Failed to flush: {e}")))?;

        debug!("Sent LSP message: {} bytes", content_length);
        Ok(())
    }

    /// Read an LSP message from the server process.
    async fn read_message_internal<R>(reader: &mut BufReader<R>) -> Result<String>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        // Read headers
        let mut content_length = 0;
        let mut line = String::new();

        loop {
            line.clear();
            let bytes_read = reader
                .read_line(&mut line)
                .await
                .map_err(|e| LspError::communication(format!("Failed to read header line: {e}")))?;

            if bytes_read == 0 {
                return Err(LspError::communication("Unexpected end of stream").into());
            }

            if line.trim().is_empty() {
                break; // End of headers
            }

            if let Some(length) = Self::parse_content_length(&line) {
                content_length = length;
            }
        }

        if content_length == 0 {
            return Err(LspError::protocol("No Content-Length header found").into());
        }

        // Read content
        let mut content = vec![0u8; content_length];
        reader
            .read_exact(&mut content)
            .await
            .map_err(|e| LspError::communication(format!("Failed to read message content: {e}")))?;

        let content_str = String::from_utf8(content)
            .map_err(|_| LspError::protocol("Invalid UTF-8 in message content"))?;

        debug!("Received LSP message: {} bytes", content_length);
        Ok(content_str)
    }

    /// Parse Content-Length header.
    pub fn parse_content_length(header: &str) -> Option<usize> {
        if header.starts_with("Content-Length:") {
            header.split(':').nth(1)?.trim().parse().ok()
        } else {
            None
        }
    }

    /// Handle incoming LSP message.
    async fn handle_incoming_message(
        content: &str,
        pending_requests: &DashMap<RequestId, oneshot::Sender<Result<Value>>>,
        outgoing: &mpsc::UnboundedSender<LspMessage>,
        workspace_configuration: &WorkspaceConfiguration,
        notification_channel: Option<&mpsc::Sender<LspNotification>>,
    ) -> Result<()> {
        let message: LspMessage = serde_json::from_str(content)
            .map_err(|e| LspError::protocol(format!("Failed to parse LSP message: {e}")))?;

        match message {
            LspMessage::Response(response) => {
                if let Some((_, sender)) = pending_requests.remove(&response.id) {
                    let result = if let Some(error) = response.error {
                        if error.code == crate::protocol::error_codes::CONTENT_MODIFIED {
                            Err(LspError::content_modified(error.message).into())
                        } else {
                            Err(LspError::json_rpc(error.message).into())
                        }
                    } else {
                        Ok(response.result.unwrap_or(Value::Null))
                    };

                    let _ = sender.send(result);
                } else {
                    debug!("Received response for unknown request: {:?}", response.id);
                }
            }
            LspMessage::Notification(notification) => {
                debug!("Received notification: {}", notification.method);
                // Forward the notification before handling it here: an application that set up
                // a channel (LspServer::with_notification_channel) may need to act on
                // notifications the bridge cannot answer itself, such as the `tsserver/request`
                // notifications Volar-based servers send and wait for a reply to.
                if let Some(channel) = notification_channel {
                    // Bounded queue: `try_send` never blocks the reader task on a slow
                    // application — that would stall every other message, including the
                    // answers servers wait for — so a full queue drops the notification
                    // (loudly) instead of letting it grow without limit.
                    match channel.try_send(notification.clone()) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            warn!(
                                "Notification channel is full; dropped '{}'",
                                notification.method
                            );
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            debug!(
                                "Notification channel receiver is gone; not forwarding '{}' anymore",
                                notification.method
                            );
                        }
                    }
                }
                // Handle server notifications (e.g., diagnostics, log messages)
                match notification.method.as_str() {
                    "textDocument/publishDiagnostics" => {
                        info!("Received diagnostics notification");
                        // Parse and route diagnostics to registered handlers
                        if let Some(params) = notification.params
                            && let Ok(diagnostics) = serde_json::from_value::<
                                lsp_types::PublishDiagnosticsParams,
                            >(params)
                        {
                            debug!(
                                "Received {} diagnostics for {:?}",
                                diagnostics.diagnostics.len(),
                                diagnostics.uri
                            );
                            // The diagnostics are stored in the response and will be handled
                            // by the LspServer/LspClient that receives this response
                        }
                    }
                    "window/logMessage" => {
                        if let Some(params) = notification.params
                            && let Ok(log_msg) =
                                serde_json::from_value::<lsp_types::LogMessageParams>(params)
                        {
                            match log_msg.typ {
                                lsp_types::MessageType::ERROR => {
                                    error!("LSP Server: {}", log_msg.message)
                                }
                                lsp_types::MessageType::WARNING => {
                                    warn!("LSP Server: {}", log_msg.message)
                                }
                                lsp_types::MessageType::INFO => {
                                    info!("LSP Server: {}", log_msg.message)
                                }
                                lsp_types::MessageType::LOG => {
                                    debug!("LSP Server: {}", log_msg.message)
                                }
                                _ => debug!("LSP Server: {}", log_msg.message),
                            }
                        }
                    }
                    "window/showMessage" => {
                        info!("Received show message notification");
                        // Parse and log window messages
                        if let Some(params) = notification.params
                            && let Ok(msg) =
                                serde_json::from_value::<lsp_types::ShowMessageParams>(params)
                        {
                            match msg.typ {
                                lsp_types::MessageType::ERROR => {
                                    error!("LSP Server Message: {}", msg.message)
                                }
                                lsp_types::MessageType::WARNING => {
                                    warn!("LSP Server Message: {}", msg.message)
                                }
                                lsp_types::MessageType::INFO => {
                                    info!("LSP Server Message: {}", msg.message)
                                }
                                lsp_types::MessageType::LOG => {
                                    debug!("LSP Server Message: {}", msg.message)
                                }
                                _ => debug!("LSP Server Message (unknown type): {}", msg.message),
                            }
                            // The message is captured in logs and will be accessible to clients
                            // that subscribe to the tracing events
                        }
                    }
                    _ => {
                        debug!("Unhandled notification: {}", notification.method);
                    }
                }
            }
            LspMessage::Request(request) => {
                debug!("Received request from server: {}", request.method);
                // JSON-RPC requires every request to be answered. Servers such as taplo block
                // all further work until their request is answered, so dropping one here
                // deadlocks the server.
                let response = Self::server_request_response(&request, workspace_configuration);
                if outgoing.send(LspMessage::Response(response)).is_err() {
                    warn!(
                        "Could not answer server request '{}': the writer task is gone",
                        request.method
                    );
                }
            }
        }

        Ok(())
    }

    /// Build the response to a request that the server sent to the client.
    ///
    /// JSON-RPC requires every request to be answered, so this always produces a response:
    /// known methods get a default result, unsupported ones get an error, and unknown
    /// methods get `MethodNotFound`.
    fn server_request_response(
        request: &LspRequest,
        workspace_configuration: &WorkspaceConfiguration,
    ) -> LspResponse {
        match request.method.as_str() {
            "workspace/configuration" => {
                // The answer must contain exactly one value per requested item: some servers
                // (taplo) panic when the answer does not match the number of items requested.
                let config_params = request.params.as_ref().and_then(|params| {
                    serde_json::from_value::<lsp_types::ConfigurationParams>(params.clone()).ok()
                });

                match config_params {
                    Some(config_params) => {
                        // Resolve every item by its section and scope URI: the same section
                        // can be requested for several scopes that need different values.
                        let values: Vec<Value> = config_params
                            .items
                            .iter()
                            .map(|item| {
                                let scope_uri = item.scope_uri.as_ref().map(|uri| uri.as_str());
                                match item.section.as_deref() {
                                    Some(section) => workspace_configuration
                                        .get(section, scope_uri)
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                    // An item that names no section asks for the whole
                                    // configuration: answer with every configured section
                                    // instead of skipping the lookup.
                                    None => {
                                        Value::Object(workspace_configuration.get_all(scope_uri))
                                    }
                                }
                            })
                            .collect();

                        debug!(
                            "Answering workspace/configuration request with {} values",
                            values.len()
                        );
                        LspResponse::success(request.id.clone(), Value::Array(values))
                    }
                    None => {
                        warn!("Unparsable workspace/configuration params; answering with an error");
                        LspResponse::error(
                            request.id.clone(),
                            LspResponseError::new(
                                error_codes::INVALID_PARAMS,
                                "Failed to parse ConfigurationParams",
                            ),
                        )
                    }
                }
            }
            "client/registerCapability" => {
                // The bridge does not act on dynamically registered client capabilities:
                // acknowledging the request would tell the server that the capability is
                // active while the bridge cannot deliver the corresponding behavior (for
                // example watched-file notifications), so the server would silently miss
                // events it relies on. Reject the request instead.
                match request.params.as_ref().and_then(|params| {
                    serde_json::from_value::<lsp_types::RegistrationParams>(params.clone()).ok()
                }) {
                    Some(reg_params) => {
                        let methods: Vec<&str> = reg_params
                            .registrations
                            .iter()
                            .map(|registration| registration.method.as_str())
                            .collect();
                        warn!(
                            "Server requested dynamic registration of {}, which the bridge does not support",
                            methods.join(", ")
                        );
                        LspResponse::error(
                            request.id.clone(),
                            LspResponseError::new(
                                error_codes::METHOD_NOT_FOUND,
                                format!(
                                    "Client does not support dynamic registration of: {}",
                                    methods.join(", ")
                                ),
                            ),
                        )
                    }
                    None => {
                        warn!(
                            "Unparsable client/registerCapability params; answering with an error"
                        );
                        LspResponse::error(
                            request.id.clone(),
                            LspResponseError::new(
                                error_codes::INVALID_PARAMS,
                                "Failed to parse registration params",
                            ),
                        )
                    }
                }
            }
            "client/unregisterCapability" => {
                // Nothing was ever dynamically registered through this bridge (registrations
                // are rejected), so there is nothing to unregister.
                warn!(
                    "Server requested client/unregisterCapability, which the bridge does not support"
                );
                LspResponse::error(
                    request.id.clone(),
                    LspResponseError::new(
                        error_codes::METHOD_NOT_FOUND,
                        "Client does not support dynamic capability registration",
                    ),
                )
            }
            "window/showMessageRequest" => {
                // There is no UI to ask the user, so a well-formed request is accepted with
                // no action selected (null); absent or unparsable params must not look
                // accepted, so they get an explicit InvalidParams error.
                match request.params.as_ref().and_then(|params| {
                    serde_json::from_value::<lsp_types::ShowMessageRequestParams>(params.clone())
                        .ok()
                }) {
                    Some(msg_params) => {
                        info!(
                            "Message request from server: {} (options: {}); no action selected",
                            msg_params.message,
                            msg_params.actions.as_ref().map_or(0, |a| a.len())
                        );
                        LspResponse::success(request.id.clone(), Value::Null)
                    }
                    None => {
                        warn!(
                            "Unparsable window/showMessageRequest params; answering with an error"
                        );
                        LspResponse::error(
                            request.id.clone(),
                            LspResponseError::new(
                                error_codes::INVALID_PARAMS,
                                "Failed to parse ShowMessageRequestParams",
                            ),
                        )
                    }
                }
            }
            "window/workDoneProgress/create"
            | "workspace/semanticTokens/refresh"
            | "workspace/codeLens/refresh"
            | "workspace/inlayHint/refresh"
            | "workspace/diagnostic/refresh"
            | "workspace/inlineValue/refresh" => {
                // These requests only ask for an acknowledgement: the bridge emits
                // no progress and has no providers to refresh, so `null` is the
                // honest success answer — an error would surface in the server as a
                // failed operation. The gating capabilities are not advertised by
                // default, so well-behaved servers should not send these at all;
                // for a _known_ method the default need not be an error.
                debug!("Acknowledging server request: {}", request.method);
                LspResponse::success(request.id.clone(), Value::Null)
            }
            method => {
                debug!("Unhandled server request: {method}");
                LspResponse::error(
                    request.id.clone(),
                    LspResponseError::new(
                        error_codes::METHOD_NOT_FOUND,
                        format!("Client does not implement {method}"),
                    ),
                )
            }
        }
    }
}

impl Drop for LspProcess {
    fn drop(&mut self) {
        // Kill the process if it's still running. This must not wait for the exit
        // status: `kill` awaits it, which needs a runtime that is actively driving
        // its scheduler, and that is not available here (Drop can run while
        // unwinding or from an async context). `start_kill` sends the signal
        // synchronously, like tokio's own `kill_on_drop` does.
        //
        // The state is read directly instead of via `is_running`, which treats an
        // errored `try_wait` as "not running": a process whose state cannot be
        // read may still be alive, so the kill is attempted for it as well —
        // sending the signal to a process that is already gone fails harmlessly.
        let mut kill_confirmed = true;
        if let Some(child) = self.process.as_mut()
            && !matches!(child.try_wait(), Ok(Some(_)))
            && let Err(e) = child.start_kill()
        {
            // The signal may not have landed: the reaper bounds its wait and
            // reports the outcome instead of polling forever for an exit that
            // may never come.
            warn!("Could not kill the LSP server process on drop: {e}");
            kill_confirmed = false;
        }

        // Hand the child to a reaper thread so its exit status is collected even
        // when no runtime is left to drive it. Dropping the handle right after
        // `start_kill` would leave the reaping to tokio's orphan queue, which is
        // only drained while a runtime is actively running; repeated drops would
        // then consume process-table entries (zombies) until this process exits.
        if let Some(mut child) = self.process.take() {
            // Already reaped (for example by `kill` or `wait`): dropping the
            // handle is clean, no reaper is needed.
            if child.try_wait().ok().flatten().is_none() {
                // The child travels to the reaper over a channel because a
                // failed `spawn` consumes its closure: keeping the handle out
                // of it leaves it available for the synchronous fallback
                // below.
                let (child_tx, child_rx) = std::sync::mpsc::channel::<Child>();
                let spawned = std::thread::Builder::new()
                    .name("lsp-process-reaper".to_string())
                    .spawn(move || {
                        if let Ok(child) = child_rx.recv() {
                            reap_killed_child(child, kill_confirmed, UNCONFIRMED_KILL_GRACE);
                        }
                    });

                match spawned {
                    Ok(_) => {
                        let _ = child_tx.send(child);
                    }
                    Err(_) => {
                        // The OS refused the reaper thread (resource
                        // exhaustion). Reap synchronously instead — bounded,
                        // so `Drop` cannot hang — rather than leave the killed
                        // child a zombie when no runtime is left to drain
                        // tokio's orphan queue.
                        reap_killed_child_bounded(child);
                    }
                }
            }
        }
    }
}

/// How long the reaper waits for a child whose kill could not be confirmed
/// before giving up: long enough for the server to exit on its own, short
/// enough that a failed `start_kill` cannot leak the reaper thread.
const UNCONFIRMED_KILL_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// Collect the exit status of a child that has been killed, so it cannot linger
/// as a zombie.
///
/// Runs on a detached thread spawned by `LspProcess`'s `Drop`: the kill signal
/// has already been sent, and [`Child::try_wait`] is synchronous and needs no
/// runtime, so this works even while the spawning runtime is shutting down.
///
/// `kill_confirmed` records whether the kill signal was delivered. SIGKILL
/// cannot be caught or ignored, so a confirmed kill ends the loop as soon as
/// the process is gone. Without confirmation the child may never exit, so the
/// wait is bounded by `grace`: the loop then ends with an error instead of
/// leaking the thread.
fn reap_killed_child(mut child: Child, kill_confirmed: bool, grace: std::time::Duration) {
    let deadline = std::time::Instant::now() + grace;
    loop {
        match child.try_wait() {
            // Reaped, or nobody can reap it anymore: stop polling.
            Ok(Some(_)) | Err(_) => break,
            // Not exited yet. A delivered SIGKILL cannot be caught or ignored,
            // so with a confirmed kill this loop ends with the process.
            Ok(None) if kill_confirmed => std::thread::sleep(std::time::Duration::from_millis(10)),
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    error!(
                        "LSP server process did not exit within {grace:?} and its kill could \
                         not be confirmed; giving up on reaping it"
                    );
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }
}

/// How long the fallback reaper in `Drop` waits before giving up (see
/// [`reap_killed_child_bounded`]).
const REAP_FALLBACK_TIMEOUT_SECS: u64 = 5;

/// Bounded variant of [`reap_killed_child`] for `Drop`'s fallback path when the
/// reaper thread could not be spawned.
///
/// The kill has already been attempted, so the exit is usually imminent, but a
/// process stuck in an uninterruptible state must not hold `Drop` open forever:
/// after the deadline the handle is dropped, falling back to tokio's orphan
/// queue (and cleanup when this process exits).
fn reap_killed_child_bounded(mut child: Child) {
    let deadline =
        std::time::Instant::now() + std::time::Duration::from_secs(REAP_FALLBACK_TIMEOUT_SECS);
    loop {
        match child.try_wait() {
            // Reaped, or nobody can reap it anymore: stop polling.
            Ok(Some(_)) | Err(_) => break,
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn error_for_code(code: i32) -> crate::error::LspError {
        let pending = DashMap::new();
        let (tx, rx) = oneshot::channel();
        pending.insert(RequestId::Number(1), tx);
        let body =
            format!(r#"{{"jsonrpc":"2.0","id":1,"error":{{"code":{code},"message":"boom"}}}}"#);
        let (outgoing_tx, _outgoing_rx) = mpsc::unbounded_channel();
        LspProcess::handle_incoming_message(
            &body,
            &pending,
            &outgoing_tx,
            &WorkspaceConfiguration::default(),
            None,
        )
        .await
        .unwrap();
        match rx.await.unwrap().unwrap_err() {
            crate::error::LspBridgeError::Lsp(e) => e,
            other => panic!("expected LspError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn content_modified_response_is_recoverable() {
        let err = error_for_code(-32801).await;
        assert!(
            matches!(err, crate::error::LspError::ContentModified { .. }),
            "{err:?}"
        );
        assert!(err.is_recoverable());
    }

    #[tokio::test]
    async fn other_rpc_errors_stay_non_recoverable() {
        let err = error_for_code(-32601).await;
        assert!(
            matches!(err, crate::error::LspError::JsonRpc { .. }),
            "{err:?}"
        );
        assert!(!err.is_recoverable());
    }

    /// Feed a raw message into the handler and return the response it sent back to the server.
    async fn response_to_request(
        body: &str,
        workspace_configuration: WorkspaceConfiguration,
    ) -> LspResponse {
        let pending = DashMap::new();
        let (outgoing_tx, mut outgoing_rx) = mpsc::unbounded_channel();

        LspProcess::handle_incoming_message(
            body,
            &pending,
            &outgoing_tx,
            &workspace_configuration,
            None,
        )
        .await
        .unwrap();

        match outgoing_rx.recv().await {
            Some(LspMessage::Response(response)) => response,
            other => panic!("expected a response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn workspace_configuration_request_answers_one_value_per_item() {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "workspace/configuration",
            "params": { "items": [{ "section": "taplo" }, {}] },
        })
        .to_string();

        let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(42));
        assert!(response.error.is_none());
        // One answer per item: the unconfigured section gets `null`, and the item
        // that names no section gets the (empty) whole configuration object.
        assert_eq!(
            response.result,
            Some(Value::Array(vec![Value::Null, serde_json::json!({}),]))
        );
    }

    #[tokio::test]
    async fn unsectioned_configuration_item_gets_the_whole_configuration() {
        // An item without a `section` asks for the whole configuration: answer with
        // every configured section instead of skipping the lookup and answering null.
        let mut workspace_configuration = WorkspaceConfiguration::default();
        workspace_configuration.insert("taplo", serde_json::json!({ "scope": "default" }));
        workspace_configuration.insert_scoped(
            "taplo",
            "file:///workspace/important",
            serde_json::json!({ "scope": "important" }),
        );

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "workspace/configuration",
            "params": { "items": [{}] },
        })
        .to_string();

        let response = response_to_request(&body, workspace_configuration.clone()).await;

        assert_eq!(
            response.result,
            Some(Value::Array(vec![serde_json::json!({
                "taplo": { "scope": "default" }
            })]))
        );

        // An item carrying a scopeUri resolves every section against that scope.
        let scoped_body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "workspace/configuration",
            "params": { "items": [{ "scopeUri": "file:///workspace/important" }] },
        })
        .to_string();

        let response = response_to_request(&scoped_body, workspace_configuration).await;

        assert_eq!(
            response.result,
            Some(Value::Array(vec![serde_json::json!({
                "taplo": { "scope": "important" }
            })]))
        );
    }

    #[tokio::test]
    async fn workspace_configuration_request_uses_configured_values() {
        let mut workspace_configuration = WorkspaceConfiguration::default();
        workspace_configuration.insert(
            "taplo",
            serde_json::json!({ "format": { "entry": "auto" } }),
        );

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "workspace/configuration",
            "params": { "items": [{ "section": "taplo" }, { "section": "other" }] },
        })
        .to_string();

        let response = response_to_request(&body, workspace_configuration).await;

        assert_eq!(
            response.result,
            Some(Value::Array(vec![
                serde_json::json!({ "format": { "entry": "auto" } }),
                Value::Null,
            ]))
        );
    }

    #[tokio::test]
    async fn workspace_configuration_scoped_values_are_resolved_per_scope() {
        // The same section requested for two different scopes: each scope must get
        // its own value, and a scope without a configured value falls back to the
        // unscoped one.
        let mut workspace_configuration = WorkspaceConfiguration::default();
        workspace_configuration.insert("taplo", serde_json::json!({ "scope": "default" }));
        workspace_configuration.insert_scoped(
            "taplo",
            "file:///workspace/important",
            serde_json::json!({ "scope": "important" }),
        );

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "workspace/configuration",
            "params": { "items": [
                { "section": "taplo", "scopeUri": "file:///workspace/important" },
                { "section": "taplo", "scopeUri": "file:///workspace/other" },
                { "section": "taplo" },
            ] },
        })
        .to_string();

        let response = response_to_request(&body, workspace_configuration).await;

        assert_eq!(
            response.result,
            Some(Value::Array(vec![
                serde_json::json!({ "scope": "important" }),
                serde_json::json!({ "scope": "default" }),
                serde_json::json!({ "scope": "default" }),
            ]))
        );
    }

    #[tokio::test]
    async fn unknown_server_request_is_answered_with_method_not_found() {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "custom/unknownRequest",
        })
        .to_string();

        let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(7));
        assert!(response.result.is_none());
        let error = response.error.expect("error response");
        assert_eq!(error.code, error_codes::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn register_capability_request_is_rejected() {
        // Acknowledging a registration would tell the server the capability is
        // active while the bridge cannot deliver the corresponding events, so
        // the request must be rejected instead.
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "client/registerCapability",
            "params": { "registrations": [{ "id": "watcher", "method": "workspace/didChangeWatchedFiles" }] },
        })
        .to_string();

        let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(3));
        assert!(response.result.is_none());
        let error = response.error.expect("error response");
        assert_eq!(error.code, error_codes::METHOD_NOT_FOUND);
        assert!(
            error.message.contains("workspace/didChangeWatchedFiles"),
            "the error names the requested capability: {}",
            error.message
        );
    }

    #[tokio::test]
    async fn unregister_capability_request_is_rejected() {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "client/unregisterCapability",
            "params": { "unregistrations": [{ "id": "watcher", "method": "workspace/didChangeWatchedFiles" }] },
        })
        .to_string();

        let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(4));
        assert!(response.result.is_none());
        let error = response.error.expect("error response");
        assert_eq!(error.code, error_codes::METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn show_message_request_is_answered_without_action() {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "window/showMessageRequest",
            "params": { "type": 4, "message": "Something happened" },
        })
        .to_string();

        let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(5));
        assert_eq!(response.result, Some(Value::Null));
    }

    #[tokio::test]
    async fn ack_only_server_requests_are_answered_with_null() {
        // These requests only ask for an acknowledgement (a progress token, a
        // provider refresh): the bridge has nothing to do, and `null` is the honest
        // success answer — an error would surface in the server as a failed
        // operation. Unknown methods still get `MethodNotFound` (see
        // `unknown_server_request_is_answered_with_method_not_found`).
        for method in [
            "window/workDoneProgress/create",
            "workspace/semanticTokens/refresh",
            "workspace/codeLens/refresh",
            "workspace/inlayHint/refresh",
            "workspace/diagnostic/refresh",
            "workspace/inlineValue/refresh",
        ] {
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": method,
            })
            .to_string();

            let response = response_to_request(&body, WorkspaceConfiguration::default()).await;

            assert_eq!(response.id, RequestId::Number(11), "{method}");
            assert_eq!(
                response.result,
                Some(Value::Null),
                "{method} must be acknowledged with null"
            );
            assert!(
                response.error.is_none(),
                "{method} must not be answered with an error"
            );
        }
    }

    #[tokio::test]
    async fn show_message_request_with_unparsable_params_is_rejected() {
        // Absent params must not look accepted: a success response tells the server
        // the request was handled (the user dismissed it), which is a lie.
        let absent = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "window/showMessageRequest",
        })
        .to_string();

        let response = response_to_request(&absent, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(6));
        assert!(response.result.is_none());
        let error = response.error.expect("error response for absent params");
        assert_eq!(error.code, error_codes::INVALID_PARAMS);

        // Params that cannot be parsed as ShowMessageRequestParams (no message).
        let malformed = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "window/showMessageRequest",
            "params": { "type": 4 },
        })
        .to_string();

        let response = response_to_request(&malformed, WorkspaceConfiguration::default()).await;

        assert_eq!(response.id, RequestId::Number(7));
        assert!(response.result.is_none());
        let error = response
            .error
            .expect("error response for unparsable params");
        assert_eq!(error.code, error_codes::INVALID_PARAMS);
    }

    /// The zombie scenario: the process is dropped when no tokio runtime is left
    /// to drive anything, so tokio's orphan queue would never be drained and
    /// nothing else would reap the killed child.
    #[test]
    fn dropping_a_process_reaps_it_when_no_runtime_is_left() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let (pid, process) = rt.block_on(async {
            let mut command = tokio::process::Command::new("node");
            command
                .arg("-e")
                .arg("setTimeout(() => {}, 60000)")
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped());
            let child = command.spawn().unwrap();
            let pid = child.id().expect("the spawned child has a pid");
            let process =
                LspProcess::new(child, Arc::new(DashMap::new()), "reap-test".to_string()).unwrap();
            (pid, process)
        });

        // No runtime may be left driving anything when the process is dropped;
        // the drop runs on this plain test thread.
        drop(rt);
        drop(process);

        #[cfg(target_os = "linux")]
        {
            // The killed child must be reaped: it may not linger in the process
            // table, neither as a running process nor as a zombie.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if std::fs::metadata(format!("/proc/{pid}")).is_err() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the child process was not reaped (still in the process table)"
                );
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }
    }

    /// Feed a raw notification into the handler and return what the application's channel
    /// received, if anything. The send happens synchronously inside the handler, so a
    /// non-blocking receive is enough.
    async fn forwarded_notification(body: &str) -> Option<LspNotification> {
        let pending = DashMap::new();
        let (outgoing_tx, _outgoing_rx) = mpsc::unbounded_channel();
        let (channel_tx, mut channel_rx) = mpsc::channel::<LspNotification>(4);

        LspProcess::handle_incoming_message(
            body,
            &pending,
            &outgoing_tx,
            &WorkspaceConfiguration::default(),
            Some(&channel_tx),
        )
        .await
        .unwrap();

        channel_rx.try_recv().ok()
    }

    #[tokio::test]
    async fn tsserver_request_notification_is_forwarded_to_the_channel() {
        // Volar-based servers (@vue/language-server 3.x) proxy tsserver through the client:
        // they send `tsserver/request` notifications and block all further work until a
        // `tsserver/response` notification comes back. The bridge must not swallow them.
        // Wire format verified against the published package: flat `[id, command, args]`.
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "tsserver/request",
            "params": [1, "_vue:projectInfo", { "file": "/workspace/App.vue", "needFileNameList": false }],
        })
        .to_string();

        let notification = forwarded_notification(&body)
            .await
            .expect("the notification was forwarded to the channel");

        assert_eq!(notification.method, "tsserver/request");
        assert_eq!(
            notification.params,
            Some(serde_json::json!([
                1,
                "_vue:projectInfo",
                { "file": "/workspace/App.vue", "needFileNameList": false }
            ]))
        );
    }

    #[tokio::test]
    async fn handled_notifications_are_forwarded_too() {
        // The bridge logs diagnostics itself, but applications may want them as well: every
        // notification reaches the channel, not just the unhandled ones.
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "textDocument/publishDiagnostics",
            "params": { "uri": "file:///workspace/App.vue", "diagnostics": [] },
        })
        .to_string();

        let notification = forwarded_notification(&body)
            .await
            .expect("handled notifications are forwarded as well");

        assert_eq!(notification.method, "textDocument/publishDiagnostics");
    }

    #[tokio::test]
    async fn a_full_notification_channel_drops_instead_of_growing() {
        // The queue is bounded: an application that drains more slowly than the
        // server emits must not be able to grow it without limit, and the reader
        // task must not block on it either (that would stall every other message).
        let pending = DashMap::new();
        let (outgoing_tx, _outgoing_rx) = mpsc::unbounded_channel();
        let (channel_tx, mut channel_rx) = mpsc::channel::<LspNotification>(1);

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "tsserver/request",
            "params": [1, "_vue:projectInfo", {}],
        })
        .to_string();

        for _ in 0..3 {
            LspProcess::handle_incoming_message(
                &body,
                &pending,
                &outgoing_tx,
                &WorkspaceConfiguration::default(),
                Some(&channel_tx),
            )
            .await
            .unwrap();
        }

        // Capacity 1: the first notification is queued, the rest are dropped.
        assert!(channel_rx.recv().await.is_some());
        assert!(matches!(
            channel_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn dropping_a_running_process_kills_it_without_blocking() {
        let mut command = tokio::process::Command::new("node");
        command
            .arg("-e")
            .arg("setTimeout(() => {}, 60000)")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped());
        // Deliberately no `kill_on_drop`: if `LspProcess::drop` stopped sending
        // the kill signal, dropping the `Child` handle would leave the process
        // running and this test would fail instead of being masked by tokio's
        // own kill-on-drop behavior.
        let child = command.spawn().unwrap();
        let pid = child.id().expect("the spawned child has a pid");

        let process =
            LspProcess::new(child, Arc::new(DashMap::new()), "drop-test".to_string()).unwrap();

        // Drop on a separate thread: if dropping blocks (for example by waiting
        // for the exit status on a runtime that is not being driven), the receive
        // times out with a clear failure instead of hanging the test forever.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(process);
            tx.send(()).unwrap();
        });

        rx.recv_timeout(std::time::Duration::from_secs(10))
            .expect("dropping LspProcess must not block");

        // The child must be gone from the process table entirely: `LspProcess::drop`
        // not only sends the kill signal, it also arranges for the exit status to
        // be reaped, so the child must not linger as a zombie either.
        #[cfg(target_os = "linux")]
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let state = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    .ok()
                    .and_then(|stat| {
                        // "<pid> (<comm>) <state> ..."; comm may contain spaces and
                        // parentheses, so split after the last ')'.
                        stat.rsplit(')').next().map(|rest| {
                            rest.trim()
                                .chars()
                                .next()
                                .expect("the state character is present")
                        })
                    });
                match state {
                    None => break, // gone: killed and reaped
                    Some(_) if std::time::Instant::now() < deadline => {
                        // Still running (no kill was sent) or killed but not yet
                        // reaped: keep waiting until the deadline passes.
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    Some(other) => {
                        panic!("the child process is still in the process table (state {other})")
                    }
                }
            }
        }
    }

    /// An unconfirmed kill must not stop the reaper from doing its job: when the
    /// child exits on its own, the reaper reaps it and returns well within the
    /// grace period instead of waiting it out.
    #[tokio::test]
    async fn reaper_returns_when_an_unconfirmed_child_exits() {
        let mut command = tokio::process::Command::new("node");
        command
            .arg("-e")
            .arg("setTimeout(() => {}, 300)")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped());
        let child = command.spawn().unwrap();
        let pid = child.id().expect("the spawned child has a pid");

        // Generous grace: the child exits on its own far within it, so the
        // reaper must return by reaping the child, not by giving up.
        let started = std::time::Instant::now();
        reap_killed_child(child, false, std::time::Duration::from_secs(10));
        let elapsed = started.elapsed();

        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the reaper did not return on the child's exit ({elapsed:?})"
        );

        #[cfg(target_os = "linux")]
        {
            // Reaped, not merely stopped: the exit status was collected, so the
            // pid must be gone from the process table (no zombie).
            assert!(
                std::fs::metadata(format!("/proc/{pid}")).is_err(),
                "the exited child was not reaped (still in the process table)"
            );
        }
    }

    /// A failed `start_kill` must not leak the reaper thread: when the kill could
    /// not be confirmed and the child never exits, the wait is bounded — the loop
    /// ends after the grace instead of polling `Ok(None)` forever.
    #[tokio::test]
    async fn reaper_gives_up_on_an_unconfirmed_child_that_stays_alive() {
        let mut command = tokio::process::Command::new("node");
        command
            .arg("-e")
            .arg("setTimeout(() => {}, 60000)") // stays alive far beyond the grace below
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            // The reaper gives up without reaping; tokio's kill-on-drop then
            // ends the abandoned child when the reaper drops it, so the test
            // leaves no stray running process behind.
            .kill_on_drop(true);
        let child = command.spawn().unwrap();
        let pid = child.id().expect("the spawned child has a pid");

        let grace = std::time::Duration::from_millis(150);
        let started = std::time::Instant::now();
        // Synchronous on this thread: with an unbounded loop this would poll
        // until the child exited (~60s) instead of ending with the grace.
        reap_killed_child(child, false, grace);
        let elapsed = started.elapsed();

        assert!(
            elapsed < grace + std::time::Duration::from_secs(5),
            "the reaper kept polling an unconfirmed, still-alive child for {elapsed:?} \
             instead of giving up after the grace"
        );

        #[cfg(target_os = "linux")]
        {
            // The abandoned child must not be left running: the reaper dropped
            // it, so kill-on-drop ended it — either reaped outright (gone from
            // the process table) or dead and awaiting reaping (state `Z`).
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let state = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    .ok()
                    .and_then(|stat| {
                        // "<pid> (<comm>) <state> ..."; comm may contain spaces and
                        // parentheses, so split after the last ')'.
                        stat.rsplit(')').next().map(|rest| {
                            rest.trim()
                                .chars()
                                .next()
                                .expect("the state character is present")
                        })
                    });
                match state {
                    None => break,      // gone: killed and reaped
                    Some('Z') => break, // dead, awaiting reaping: no longer running
                    Some(_) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    Some(other) => panic!(
                        "the abandoned child is still running (state {other}): \
                         kill-on-drop did not end it"
                    ),
                }
            }
        }
    }
}
