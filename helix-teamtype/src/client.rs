use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    path::Path,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::mpsc,
    task::JoinHandle,
    time,
};

use crate::{
    protocol::{
        CloseParams, CursorParams, EditParams, IncomingCursorParams, IncomingEditParams, OpenParams,
    },
    state::TeamtypeFileState,
};

/// Maximum payload size for JSON-RPC messages (16 MB)
const MAX_PAYLOAD_SIZE: usize = 16 * 1024 * 1024;

/// Default timeout for Teamtype operations
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub enum IncomingNotification {
    Edit(IncomingEditParams),
    Cursor(IncomingCursorParams),
}

/// Connection state of the Teamtype client
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Client is connected and ready
    Connected,
    /// Client is disconnected or connection failed
    Disconnected,
    /// Client encountered an error
    Error,
}

pub struct TeamtypeClient {
    child: Child,
    stdin: Arc<tokio::sync::Mutex<BufWriter<ChildStdin>>>,
    next_id: AtomicU64,
    file_states: HashMap<String, TeamtypeFileState>,
    notifications: mpsc::UnboundedReceiver<IncomingNotification>,
    shutdown: Arc<AtomicBool>,
    /// Background task handles
    reader_task: Option<JoinHandle<()>>,
    stderr_task: Option<JoinHandle<()>>,
    /// Connection state
    state: parking_lot::RwLock<ConnectionState>,
}

impl Drop for TeamtypeClient {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        
        // Signal shutdown to tasks by setting the flag
        // The tasks check this flag and will exit gracefully
        // We don't await them here since Drop must be synchronous
        
        // Abort the tasks to ensure they stop quickly
        if let Some(handle) = self.reader_task.take() {
            handle.abort();
        }
        if let Some(handle) = self.stderr_task.take() {
            handle.abort();
        }
        
        // Finally kill the child process
        let _ = self.child.kill();
        let _ = self.child.wait();
        
        *self.state.write() = ConnectionState::Disconnected;
    }
}

impl TeamtypeClient {
    pub async fn connect(command: &[String], root: &Path) -> Result<Self> {
        let (executable, args) = command
            .split_first()
            .ok_or_else(|| anyhow!("teamtype command must not be empty"))?;
        let mut child = Command::new(executable)
            .args(args)
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| {
                format!(
                    "failed to spawn Teamtype client command `{}` in {}",
                    command.join(" "),
                    root.display()
                )
            })?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("failed to capture Teamtype stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("failed to capture Teamtype stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("failed to capture Teamtype stderr"))?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let (notification_tx, notification_rx) = mpsc::unbounded_channel();
        
        let reader_shutdown = Arc::clone(&shutdown);
        let reader_task = tokio::spawn(spawn_reader(stdout, notification_tx, reader_shutdown));
        let stderr_task = tokio::spawn(spawn_stderr_logger(stderr));

        Ok(Self {
            child,
            stdin: Arc::new(tokio::sync::Mutex::new(BufWriter::new(stdin))),
            next_id: AtomicU64::new(1),
            file_states: HashMap::new(),
            notifications: notification_rx,
            shutdown,
            reader_task: Some(reader_task),
            stderr_task: Some(stderr_task),
            state: parking_lot::RwLock::new(ConnectionState::Connected),
        })
    }

    /// Returns the current connection state
    pub fn connection_state(&self) -> ConnectionState {
        *self.state.read()
    }

    /// Check if the client is connected and ready
    pub fn is_connected(&self) -> bool {
        self.connection_state() == ConnectionState::Connected
    }

    /// Mark the connection as having encountered an error
    pub fn mark_error(&self) {
        *self.state.write() = ConnectionState::Error;
    }

    pub async fn open_document(&mut self, uri: String, content: String) -> Result<()> {
        self.send_request(
            "open",
            OpenParams {
                uri: uri.clone(),
                content,
            },
        ).await?;
        self.file_states.insert(uri, TeamtypeFileState::default());
        Ok(())
    }

    pub async fn close_document(&mut self, uri: &str) -> Result<()> {
        self.send_notification(
            "close",
            CloseParams {
                uri: uri.to_owned(),
            },
        ).await?;
        self.file_states.remove(uri);
        Ok(())
    }

    pub async fn send_local_edit(&mut self, uri: &str, delta: crate::protocol::Delta) -> Result<()> {
        let revision = self
            .file_states
            .get(uri)
            .ok_or_else(|| anyhow!("document is not tracked by Teamtype client: {uri}"))?
            .daemon_revision;
        self.send_request(
            "edit",
            EditParams {
                uri: uri.to_owned(),
                revision,
                delta,
            },
        ).await?;
        if let Some(state) = self.file_states.get_mut(uri) {
            state.editor_revision += 1;
        }
        Ok(())
    }

    pub async fn send_cursor(&mut self, uri: &str, ranges: Vec<helix_lsp::lsp::Range>) -> Result<()> {
        self.send_request(
            "cursor",
            CursorParams {
                uri: uri.to_owned(),
                ranges,
            },
        ).await
    }

    pub fn accept_remote_edit(&mut self, uri: &str) {
        if let Some(state) = self.file_states.get_mut(uri) {
            state.daemon_revision += 1;
        }
    }

    pub fn pop_notifications(&mut self) -> Vec<IncomingNotification> {
        let mut notifications = Vec::new();
        while let Ok(notification) = self.notifications.try_recv() {
            notifications.push(notification);
        }
        notifications
    }

    async fn send_request<T: serde::Serialize>(&self, method: &str, params: T) -> Result<()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send_jsonrpc(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })).await
    }

    async fn send_notification<T: serde::Serialize>(&self, method: &str, params: T) -> Result<()> {
        self.send_jsonrpc(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        })).await
    }

    async fn send_jsonrpc(&self, value: Value) -> Result<()> {
        let payload = serde_json::to_vec(&value)?;
        
        // Check payload size before sending
        if payload.len() > MAX_PAYLOAD_SIZE {
            return Err(anyhow!(
                "Teamtype payload size {} exceeds maximum of {}",
                payload.len(),
                MAX_PAYLOAD_SIZE
            ));
        }
        
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(format!("Content-Length: {}\r\n\r\n", payload.len()).as_bytes())
            .await?;
        stdin.write_all(&payload).await?;
        stdin.flush().await?;
        Ok(())
    }

    /// Send a JSON-RPC message with a timeout
    pub async fn send_jsonrpc_with_timeout(&self, value: Value, timeout: Duration) -> Result<()> {
        match time::timeout(timeout, self.send_jsonrpc(value)).await {
            Ok(result) => result,
            Err(_) => {
                self.mark_error();
                Err(anyhow!("Teamtype operation timed out after {:?}", timeout))
            }
        }
    }

    /// Send a request with a timeout
    pub async fn send_request_with_timeout<T: serde::Serialize>(
        &self,
        method: &str,
        params: T,
        timeout: Duration,
    ) -> Result<()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send_jsonrpc_with_timeout(
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }),
            timeout,
        )
        .await
    }
}

#[derive(Debug, Deserialize)]
struct JsonRpcNotification {
    method: String,
    #[serde(default)]
    params: Value,
}

async fn spawn_reader(
    stdout: ChildStdout,
    notifications: mpsc::UnboundedSender<IncomingNotification>,
    shutdown: Arc<AtomicBool>,
) {
    let mut reader = BufReader::new(stdout);
    while !shutdown.load(Ordering::Relaxed) {
        let payload = match read_jsonrpc_payload(&mut reader).await {
            Ok(Some(p)) => p,
            Ok(None) => break,
            Err(_) => break,
        };
        let Ok(notification) = serde_json::from_slice::<JsonRpcNotification>(&payload) else {
            continue;
        };
        let parsed = match notification.method.as_str() {
            "edit" => serde_json::from_value::<IncomingEditParams>(notification.params)
                .ok()
                .map(IncomingNotification::Edit),
            "cursor" => serde_json::from_value::<IncomingCursorParams>(notification.params)
                .ok()
                .map(IncomingNotification::Cursor),
            _ => None,
        };
        if let Some(message) = parsed {
            if let Err(_) = notifications.send(message) {
                // Channel closed, receiver dropped
                break;
            }
            // Notify that a client has notifications available
            crate::notify_client_has_notifications();
        }
    }
}

async fn spawn_stderr_logger(stderr: ChildStderr) {
    let reader = BufReader::new(stderr);
    let mut lines = reader.lines();
    while let Ok(Some(line)) = lines.next_line().await {
        log::warn!("teamtype daemon: {line}");
    }
}

async fn read_jsonrpc_payload<R: AsyncBufReadExt + AsyncReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut content_length = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(None);
        }
        if line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("content-length:") {
            content_length = rest.trim().parse::<usize>().ok();
        }
    }

    let Some(length) = content_length else {
        return Ok(None);
    };

    // Check if payload exceeds maximum size
    if length > MAX_PAYLOAD_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "JSON-RPC payload size {} exceeds maximum of {}",
                length, MAX_PAYLOAD_SIZE
            ),
        ));
    }

    let mut payload = vec![0_u8; length];
    reader.read_exact(&mut payload).await?;
    Ok(Some(payload))
}
