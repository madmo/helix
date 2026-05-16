use anyhow::{anyhow, Result};
use helix_core::{text_annotations::InlineAnnotation, ChangeSet, Rope, Selection};
use helix_lsp::{lsp, util::lsp_pos_to_pos, OffsetEncoding};
use helix_teamtype::{
    convert::{changeset_to_delta, delta_to_transaction, selection_to_ranges},
    find_teamtype_root, IncomingNotification, TeamtypeClient,
};
use helix_view::{editor::TeamtypeDocumentState, DocumentId, Editor, ViewId};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
};
use url::Url;

enum OutboundEvent {
    Edit {
        path: PathBuf,
        delta: helix_teamtype::protocol::Delta,
    },
    Cursor {
        path: PathBuf,
        ranges: Vec<lsp::Range>,
    },
}

static OUTBOUND_EVENTS: Lazy<Mutex<VecDeque<OutboundEvent>>> =
    Lazy::new(|| Mutex::new(VecDeque::new()));

pub fn is_tracked_path(editor: &Editor, path: &Path) -> bool {
    editor.teamtype.documents.contains_key(path)
}

pub fn open_document(
    editor: &mut Editor,
    path: &Path,
    content: String,
    command: &[String],
) -> Result<()> {
    let root = find_teamtype_root(path)
        .ok_or_else(|| anyhow!("document is not in a Teamtype-enabled directory"))?;
    let uri = path_to_uri(path)?;

    if !editor.teamtype.clients.contains_key(&root) {
        let client = TeamtypeClient::connect(command, &root)?;
        editor.teamtype.clients.insert(root.clone(), client);
    }
    let client = editor
        .teamtype
        .clients
        .get_mut(&root)
        .ok_or_else(|| anyhow!("failed to get Teamtype client after creating it"))?;
    client.open_document(uri.clone(), content)?;
    editor
        .teamtype
        .documents
        .insert(path.to_path_buf(), TeamtypeDocumentState { root, uri });
    Ok(())
}

pub fn close_document(editor: &mut Editor, path: &Path) -> Result<()> {
    let Some(tracked) = editor.teamtype.documents.remove(path) else {
        return Ok(());
    };
    if let Some(client) = editor.teamtype.clients.get_mut(&tracked.root) {
        client.close_document(&tracked.uri)?;
    }
    Ok(())
}

pub fn send_edit(path: &Path, old_text: &Rope, changes: &ChangeSet) -> Result<()> {
    let deltas = changeset_to_delta(old_text, changes);
    if deltas.is_empty() {
        return Ok(());
    }

    // This is a workaround since teamtype currently does not support edit events with multiple deltas
    for delta in deltas {
        OUTBOUND_EVENTS.lock().push_back(OutboundEvent::Edit {
            path: path.to_path_buf(),
            delta: vec![delta],
        });
    }

    Ok(())
}

pub fn send_cursor(path: &Path, text: &Rope, selection: &Selection) -> Result<()> {
    let ranges = selection_to_ranges(text, selection);
    OUTBOUND_EVENTS.lock().push_back(OutboundEvent::Cursor {
        path: path.to_path_buf(),
        ranges,
    });
    Ok(())
}

pub fn poll_all(editor: &mut Editor) -> bool {
    let outbound: Vec<_> = OUTBOUND_EVENTS.lock().drain(..).collect();
    for event in outbound {
        match event {
            OutboundEvent::Edit { path, delta } => {
                if let Some(tracked) = editor.teamtype.documents.get(&path).cloned() {
                    if let Some(client) = editor.teamtype.clients.get_mut(&tracked.root) {
                        if let Err(err) = client.send_local_edit(&tracked.uri, delta) {
                            editor.set_warning(format!("Teamtype edit send failed: {err}"));
                        }
                    }
                }
            }
            OutboundEvent::Cursor { path, ranges } => {
                if let Some(tracked) = editor.teamtype.documents.get(&path).cloned() {
                    if let Some(client) = editor.teamtype.clients.get_mut(&tracked.root) {
                        if let Err(err) = client.send_cursor(&tracked.uri, ranges) {
                            editor.set_warning(format!("Teamtype cursor send failed: {err}"));
                        }
                    }
                }
            }
        }
    }

    let (pending_edits, follow_target, had_cursor_update) = {
        let mut uri_to_path = HashMap::new();
        for (path, tracked) in &editor.teamtype.documents {
            uri_to_path.insert((tracked.root.clone(), tracked.uri.clone()), path.clone());
        }

        let mut pending_edits = Vec::new();
        let mut cursor_updates = Vec::new();
        for (root, client) in &mut editor.teamtype.clients {
            for notification in client.pop_notifications() {
                match notification {
                    IncomingNotification::Edit(edit) => {
                        let key = (root.clone(), edit.uri.clone());
                        if let Some(path) = uri_to_path.get(&key) {
                            client.accept_remote_edit(&edit.uri);
                            pending_edits.push((path.clone(), edit.delta));
                        }
                    }
                    IncomingNotification::Cursor(cursor) => {
                        cursor_updates.push(helix_teamtype::RemoteCursor {
                            user_id: cursor.userid,
                            name: cursor.name,
                            uri: cursor.uri,
                            ranges: cursor.ranges,
                        });
                    }
                }
            }
        }

        let had_cursor_update = !cursor_updates.is_empty();
        for cursor in cursor_updates {
            editor
                .teamtype
                .cursors
                .insert(cursor.user_id.clone(), cursor);
        }

        let follow_target = editor
            .teamtype
            .following_user_id
            .as_ref()
            .and_then(|user_id| editor.teamtype.cursors.get(user_id))
            .and_then(|cursor| {
                Url::parse(&cursor.uri)
                    .ok()
                    .and_then(|url| url.to_file_path().ok())
                    .and_then(|path| cursor.ranges.first().copied().map(|range| (path, range)))
            });

        (pending_edits, follow_target, had_cursor_update)
    };

    let mut changed = false;
    for (path, delta) in pending_edits {
        let Some((doc_id, view_id)) = find_open_document(editor, &path) else {
            continue;
        };
        if let Some(doc) = editor.document_mut(doc_id) {
            let transaction = delta_to_transaction(doc.text(), &delta);
            changed |= doc.apply_temporary(&transaction, view_id);
        }
    }

    if let Some((path, range)) = follow_target {
        if let Some((doc_id, view_id)) = find_open_document(editor, &path) {
            if let Some(doc) = editor.document_mut(doc_id) {
                let start = lsp_pos_to_pos(doc.text(), range.start, OffsetEncoding::Utf32);
                let end = lsp_pos_to_pos(doc.text(), range.end, OffsetEncoding::Utf32);
                if let (Some(anchor), Some(head)) = (start, end) {
                    doc.set_selection(view_id, Selection::single(anchor, head));
                    changed = true;
                }
            }
        }
    }

    if had_cursor_update {
        changed |= update_remote_cursor_inlays(editor);
    }

    changed
}

pub fn refresh_remote_cursor_inlays(editor: &mut Editor) -> bool {
    update_remote_cursor_inlays(editor)
}

pub fn info_summary(editor: &Editor) -> String {
    let mut out = format!(
        "Teamtype clients: {}\nTracked files: {}\nRemote cursors: {}",
        editor.teamtype.clients.len(),
        editor.teamtype.documents.len(),
        editor.teamtype.cursors.len()
    );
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

fn find_open_document(editor: &Editor, path: &Path) -> Option<(DocumentId, ViewId)> {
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
