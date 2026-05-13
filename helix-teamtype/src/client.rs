use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    io::{BufRead, BufReader, BufWriter, Write},
    path::Path,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
};

use crate::{
    protocol::{
        CloseParams, CursorParams, EditParams, IncomingCursorParams, IncomingEditParams, OpenParams,
    },
    state::TeamtypeFileState,
};

#[derive(Debug, Clone)]
pub enum IncomingNotification {
    Edit(IncomingEditParams),
    Cursor(IncomingCursorParams),
}

pub struct TeamtypeClient {
    child: Child,
    stdin: Mutex<BufWriter<ChildStdin>>,
    next_id: AtomicU64,
    file_states: HashMap<String, TeamtypeFileState>,
    notifications: Arc<Mutex<VecDeque<IncomingNotification>>>,
    shutdown: Arc<AtomicBool>,
}

impl Drop for TeamtypeClient {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl TeamtypeClient {
    pub fn connect(command: &[String], root: &Path) -> Result<Self> {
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
        let notifications = Arc::new(Mutex::new(VecDeque::new()));
        spawn_reader(stdout, Arc::clone(&notifications), Arc::clone(&shutdown));
        spawn_stderr_logger(stderr);

        Ok(Self {
            child,
            stdin: Mutex::new(BufWriter::new(stdin)),
            next_id: AtomicU64::new(1),
            file_states: HashMap::new(),
            notifications,
            shutdown,
        })
    }

    pub fn open_document(&mut self, uri: String, content: String) -> Result<()> {
        self.send_request(
            "open",
            OpenParams {
                uri: uri.clone(),
                content,
            },
        )?;
        self.file_states.insert(uri, TeamtypeFileState::default());
        Ok(())
    }

    pub fn close_document(&mut self, uri: &str) -> Result<()> {
        self.send_notification(
            "close",
            CloseParams {
                uri: uri.to_owned(),
            },
        )?;
        self.file_states.remove(uri);
        Ok(())
    }

    pub fn send_local_edit(&mut self, uri: &str, delta: crate::protocol::Delta) -> Result<()> {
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
        )?;
        if let Some(state) = self.file_states.get_mut(uri) {
            state.editor_revision += 1;
        }
        Ok(())
    }

    pub fn send_cursor(&mut self, uri: &str, ranges: Vec<helix_lsp::lsp::Range>) -> Result<()> {
        self.send_request(
            "cursor",
            CursorParams {
                uri: uri.to_owned(),
                ranges,
            },
        )
    }

    pub fn accept_remote_edit(&mut self, uri: &str) {
        if let Some(state) = self.file_states.get_mut(uri) {
            state.daemon_revision += 1;
        }
    }

    pub fn pop_notifications(&self) -> Vec<IncomingNotification> {
        match self.notifications.lock() {
            Ok(mut queue) => queue.drain(..).collect(),
            Err(e) => {
                log::error!("teamtype notifications mutex poisoned, recovering");
                e.into_inner().drain(..).collect()
            }
        }
    }

    fn send_request<T: serde::Serialize>(&self, method: &str, params: T) -> Result<()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send_jsonrpc(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
    }

    fn send_notification<T: serde::Serialize>(&self, method: &str, params: T) -> Result<()> {
        self.send_jsonrpc(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
    }

    fn send_jsonrpc(&self, value: Value) -> Result<()> {
        let payload = serde_json::to_vec(&value)?;
        let mut stdin = match self.stdin.lock() {
            Ok(guard) => guard,
            Err(e) => {
                log::error!("teamtype stdin mutex poisoned, recovering");
                e.into_inner()
            }
        };
        write!(stdin, "Content-Length: {}\r\n\r\n", payload.len())?;
        stdin.write_all(&payload)?;
        stdin.flush()?;
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct JsonRpcNotification {
    method: String,
    #[serde(default)]
    params: Value,
}

fn spawn_reader(
    stdout: ChildStdout,
    notifications: Arc<Mutex<VecDeque<IncomingNotification>>>,
    shutdown: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        while !shutdown.load(Ordering::Relaxed) {
            let payload = match read_jsonrpc_payload(&mut reader) {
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
                match notifications.lock() {
                    Ok(mut queue) => queue.push_back(message),
                    Err(e) => e.into_inner().push_back(message),
                }
            }
        }
    });
}

fn spawn_stderr_logger(stderr: std::process::ChildStderr) {
    thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines() {
            match line {
                Ok(text) => log::warn!("teamtype daemon: {text}"),
                Err(_) => break,
            }
        }
    });
}

fn read_jsonrpc_payload<R: BufRead>(reader: &mut R) -> std::io::Result<Option<Vec<u8>>> {
    let mut content_length = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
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
    let mut payload = vec![0_u8; length];
    reader.read_exact(&mut payload)?;
    Ok(Some(payload))
}
