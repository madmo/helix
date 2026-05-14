use anyhow::{anyhow, Result};
use helix_core::{text_annotations::InlineAnnotation, ChangeSet, Rope, Selection};
use helix_lsp::{lsp, util::lsp_pos_to_pos, OffsetEncoding};
use helix_teamtype::{
    convert::{changeset_to_delta, selection_to_ranges},
    find_teamtype_root, IncomingNotification, TeamtypeClient,
};
use helix_view::{editor::TeamtypeDocumentState, DocumentId, Editor, ViewId};
use once_cell::sync::Lazy;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Mutex,
};
use url::Url;
use tokio::sync::mpsc;
use futures_util::{Stream, task::AtomicWaker};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{pin::Pin, task::{Context, Poll}};

/// Maximum number of outbound events to queue before dropping
const OUTBOUND_EVENT_CHANNEL_CAPACITY: usize = 1000;

/// Maximum number of incoming notifications to queue
const INCOMING_EVENT_CHANNEL_CAPACITY: usize = 1000;

pub enum OutboundEvent {
    Edit {
        path: PathBuf,
        delta: helix_teamtype::protocol::Delta,
    },
    Cursor {
        path: PathBuf,
        ranges: Vec<lsp::Range>,
    },
}

// Channel for outbound events (edit/cursor operations)
// Uses bounded channel to prevent memory bloat from rapid typing
static EVENT_CHANNEL: Lazy<(
    mpsc::Sender<OutboundEvent>,
    Mutex<Option<mpsc::Receiver<OutboundEvent>>>,
)> = Lazy::new(|| {
    let (tx, rx) = mpsc::channel(OUTBOUND_EVENT_CHANNEL_CAPACITY);
    (tx, Mutex::new(Some(rx)))
});

// Channel for incoming events from teamtype daemon
static INCOMING_CHANNEL: Lazy<(
    mpsc::Sender<(PathBuf, helix_teamtype::IncomingNotification)>,
    Mutex<Option<mpsc::Receiver<(PathBuf, helix_teamtype::IncomingNotification)>>>,
)> = Lazy::new(|| {
    let (tx, rx) = mpsc::channel(INCOMING_EVENT_CHANNEL_CAPACITY);
    (tx, Mutex::new(Some(rx)))
});

// Notification system for when teamtype clients have messages available
static CLIENT_NOTIFICATIONS_WAKER: Lazy<AtomicWaker> = Lazy::new(AtomicWaker::new);
static HAS_CLIENT_NOTIFICATIONS: Lazy<AtomicBool> = Lazy::new(|| AtomicBool::new(false));

pub struct ClientNotificationStream;

impl ClientNotificationStream {
    pub fn new() -> Self {
        Self
    }
}

impl Stream for ClientNotificationStream {
    type Item = ();

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if HAS_CLIENT_NOTIFICATIONS.load(Ordering::Relaxed) {
            HAS_CLIENT_NOTIFICATIONS.store(false, Ordering::Relaxed);
            Poll::Ready(Some(()))
        } else {
            CLIENT_NOTIFICATIONS_WAKER.register(cx.waker());
            // Double check after registering
            if HAS_CLIENT_NOTIFICATIONS.load(Ordering::Relaxed) {
                HAS_CLIENT_NOTIFICATIONS.store(false, Ordering::Relaxed);
                Poll::Ready(Some(()))
            } else {
                Poll::Pending
            }
        }
    }
}

pub fn take_event_receiver() -> Option<mpsc::Receiver<OutboundEvent>> {
    EVENT_CHANNEL.1.lock().unwrap().take()
}

pub fn take_incoming_receiver() -> Option<mpsc::Receiver<(PathBuf, helix_teamtype::IncomingNotification)>> {
    INCOMING_CHANNEL.1.lock().unwrap().take()
}

pub fn is_tracked_path(editor: &Editor, path: &Path) -> bool {
    editor.teamtype.documents.contains_key(path)
}

pub async fn open_document(
    editor: &mut Editor,
    path: &Path,
    content: String,
    command: &[String],
) -> Result<()> {
    let root = find_teamtype_root(path)
        .ok_or_else(|| anyhow!("document is not in a Teamtype-enabled directory"))?;
    let uri = path_to_uri(path)?;

    if !editor.teamtype.clients.contains_key(&root) {
        let client = TeamtypeClient::connect(command, &root).await?;
        editor.teamtype.clients.insert(root.clone(), client);
    }
    let client = editor
        .teamtype
        .clients
        .get_mut(&root)
        .ok_or_else(|| anyhow!("failed to get Teamtype client after creating it"))?;
    client.open_document(uri.clone(), content).await?;
    editor
        .teamtype
        .documents
        .insert(path.to_path_buf(), TeamtypeDocumentState { root, uri });
    Ok(())
}

pub async fn close_document(editor: &mut Editor, path: &Path) -> Result<()> {
    let Some(tracked) = editor.teamtype.documents.remove(path) else {
        return Ok(());
    };
    if let Some(client) = editor.teamtype.clients.get_mut(&tracked.root) {
        client.close_document(&tracked.uri).await?;
    }
    Ok(())
}

pub fn send_edit(path: &Path, old_text: &Rope, changes: &ChangeSet) -> Result<()> {
    let delta = changeset_to_delta(old_text, changes);
    if delta.is_empty() {
        return Ok(());
    }
    
    // Split into separate single-operation deltas (teamtype limitation)
    for delta_entry in delta {
        let single_delta = vec![delta_entry];
        // Use try_send to avoid blocking; drop event if channel is full
        // This is acceptable because rapid edits will be superseded by later ones
        let _ = EVENT_CHANNEL.0.try_send(OutboundEvent::Edit {
            path: path.to_path_buf(),
            delta: single_delta,
        });
    }
    Ok(())
}

pub fn send_cursor(path: &Path, text: &Rope, selection: &Selection) -> Result<()> {
    let ranges = selection_to_ranges(text, selection);
    // Use try_send to avoid blocking; drop event if channel is full
    // Cursor updates are less critical and frequent
    let _ = EVENT_CHANNEL.0.try_send(OutboundEvent::Cursor {
        path: path.to_path_buf(),
        ranges,
    });
    Ok(())
}

pub fn notify_incoming_event(path: PathBuf, notification: helix_teamtype::IncomingNotification) {
    // Use try_send to avoid blocking; drop notification if channel is full
    let _ = INCOMING_CHANNEL.0.try_send((path, notification));
}

pub fn notify_client_has_notifications() {
    HAS_CLIENT_NOTIFICATIONS.store(true, Ordering::Relaxed);
    CLIENT_NOTIFICATIONS_WAKER.wake();
}

pub async fn poll_and_send_incoming_events(editor: &mut Editor) {
    let mut uri_to_path = HashMap::new();
    for (path, tracked) in &editor.teamtype.documents {
        uri_to_path.insert((tracked.root.clone(), tracked.uri.clone()), path.clone());
    }

    for (root, client) in &mut editor.teamtype.clients {
        for notification in client.pop_notifications() {
            match &notification {
                IncomingNotification::Edit(edit) => {
                    let key = (root.clone(), edit.uri.clone());
                    if let Some(path) = uri_to_path.get(&key) {
                        client.accept_remote_edit(&edit.uri);
                        notify_incoming_event(path.clone(), notification.clone());
                    }
                }
                IncomingNotification::Cursor(cursor) => {
                    let key = (root.clone(), cursor.uri.clone());
                    if let Some(path) = uri_to_path.get(&key) {
                        notify_incoming_event(path.clone(), notification.clone());
                    }
                }
            }
        }
    }
}

pub fn refresh_remote_cursor_inlays(editor: &mut Editor) -> bool {
    update_remote_cursor_inlays(editor)
}

pub fn info_summary(editor: &Editor) -> String {
    use helix_teamtype::ConnectionState;
    
    let mut out = format!(
        "Teamtype clients: {}\nTracked files: {}\nRemote cursors: {}",
        editor.teamtype.clients.len(),
        editor.teamtype.documents.len(),
        editor.teamtype.cursors.len()
    );
    
    // Show connection state for each client
    for (root, client) in &editor.teamtype.clients {
        let state = client.connection_state();
        let state_str = match state {
            ConnectionState::Connected => "connected",
            ConnectionState::Disconnected => "disconnected",
            ConnectionState::Error => "error",
        };
        out.push_str(&format!("\n- {}: {}", root.display(), state_str));
    }
    
    for cursor in editor.teamtype.cursors.values() {
        let label = cursor.name.as_deref().unwrap_or("unknown");
        if let Some(range) = cursor.ranges.first() {
            out.push_str(&format!(
                "\n- {} ({}) at {}:{}:{}",
                label,
                cursor.user_id,
                cursor.uri,
                range.start.line + 1,
                range.start.character + 1
            ));
        }
    }
    out
}

pub fn set_follow_user(editor: &mut Editor, user_id: Option<String>) {
    editor.teamtype.following_user_id = user_id;
}

pub fn jump_to_cursor(editor: &mut Editor, user_id: Option<&str>) -> Result<()> {
    let cursor = {
        if editor.teamtype.cursors.is_empty() {
            return Err(anyhow!("no remote Teamtype cursors available"));
        }
        let selected = if let Some(id) = user_id {
            editor.teamtype.cursors.get(id)
        } else {
            editor.teamtype.cursors.values().next()
        };
        selected
            .cloned()
            .ok_or_else(|| anyhow!("requested Teamtype cursor not found"))?
    };

    let path = Url::parse(&cursor.uri)
        .ok()
        .and_then(|url| url.to_file_path().ok())
        .ok_or_else(|| anyhow!("cursor URI is not a local file URI: {}", cursor.uri))?;

    let mut target = None;
    for (view, _) in editor.tree.views() {
        let doc_id = view.doc;
        if editor
            .document(doc_id)
            .and_then(|doc| doc.path())
            .is_some_and(|doc_path| doc_path == &path)
        {
            target = Some((view.id, doc_id));
            break;
        }
    }

    let (view_id, doc_id) = target.ok_or_else(|| anyhow!("cursor file is not open in Helix"))?;
    let Some(first_range) = cursor.ranges.first().copied() else {
        return Err(anyhow!("cursor has no ranges"));
    };

    let doc = editor
        .document_mut(doc_id)
        .ok_or_else(|| anyhow!("target document disappeared"))?;
    let start = lsp_pos_to_pos(doc.text(), first_range.start, OffsetEncoding::Utf32)
        .ok_or_else(|| anyhow!("invalid Teamtype cursor start position"))?;
    let end = lsp_pos_to_pos(doc.text(), first_range.end, OffsetEncoding::Utf32)
        .ok_or_else(|| anyhow!("invalid Teamtype cursor end position"))?;
    doc.set_selection(view_id, Selection::single(start, end));
    editor.tree.focus = view_id;
    editor.set_status("Jumped to Teamtype cursor");
    Ok(())
}

pub fn followed_user_id(editor: &Editor) -> Option<String> {
    editor.teamtype.following_user_id.clone()
}

pub fn current_cursor_ids(editor: &Editor) -> Vec<String> {
    editor.teamtype.cursors.keys().cloned().collect()
}

fn path_to_uri(path: &Path) -> Result<String> {
    Url::from_file_path(path)
        .map(|url| url.to_string())
        .map_err(|_| anyhow!("failed to convert {} to file URI", path.display()))
}

fn update_remote_cursor_inlays(editor: &mut Editor) -> bool {
    let cursors_by_path = {
        let mut by_path: HashMap<PathBuf, Vec<(String, lsp::Position)>> = HashMap::new();
        for cursor in editor.teamtype.cursors.values() {
            let Some(path) = Url::parse(&cursor.uri)
                .ok()
                .and_then(|url| url.to_file_path().ok())
            else {
                continue;
            };

            let label = cursor
                .name
                .as_deref()
                .filter(|name| !name.is_empty())
                .unwrap_or(&cursor.user_id)
                .to_string();
            let Some(range) = cursor.ranges.first() else {
                continue;
            };
            by_path.entry(path).or_default().push((label, range.end));
        }
        by_path
    };

    let mut changed = false;
    for doc in editor.documents_mut() {
        let Some(path) = doc.path().cloned() else {
            continue;
        };
        let selections: Vec<ViewId> = doc.selections().keys().copied().collect();
        if let Some(cursor_entries) = cursors_by_path.get(&path) {
            let mut annotations = Vec::new();
            for (label, position) in cursor_entries {
                let Some(char_idx) = lsp_pos_to_pos(doc.text(), *position, OffsetEncoding::Utf32)
                else {
                    continue;
                };
                annotations.push(InlineAnnotation::new(char_idx, format!(" ‹{label}›")));
            }
            for view_id in selections {
                doc.set_remote_cursor_inlay_hints(view_id, annotations.clone());
                changed = true;
            }
        } else {
            for view_id in selections {
                doc.set_remote_cursor_inlay_hints(view_id, Vec::new());
                changed = true;
            }
        }
    }

    changed
}

pub fn find_open_document(editor: &Editor, path: &Path) -> Option<(DocumentId, ViewId)> {
    for (view, _) in editor.tree.views() {
        let doc_id = view.doc;
        if editor
            .document(doc_id)
            .and_then(|doc| doc.path())
            .is_some_and(|doc_path| doc_path == path)
        {
            return Some((doc_id, view.id));
        }
    }
    None
}
