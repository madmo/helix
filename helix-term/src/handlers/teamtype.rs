use helix_event::register_hook;
use helix_teamtype::find_teamtype_root;
use helix_view::events::{
    DocumentDidChange, DocumentDidClose, DocumentDidOpen, SelectionDidChange,
};

use helix_view::handlers::Handlers;

pub(super) fn register_hooks(_handlers: &Handlers) {
    register_hook!(move |event: &mut DocumentDidOpen<'_>| {
        if !event.editor.config().teamtype.enable {
            return Ok(());
        }

        let (path, content) = {
            let Some(doc) = event.editor.document(event.doc) else {
                return Ok(());
            };
            let Some(path) = doc.path().cloned() else {
                return Ok(());
            };
            (path, doc.text().to_string())
        };
        let command = event.editor.config().teamtype.command.clone();
        if find_teamtype_root(&path).is_none() {
            return Ok(());
        }

        if let Err(error) = crate::teamtype::open_document(event.editor, &path, content, &command) {
            event
                .editor
                .set_warning(format!("Teamtype open failed: {error}"));
        } else {
            crate::teamtype::handle_all_outbound_events(event.editor);
            let changed = crate::teamtype::refresh_remote_cursor_inlays(event.editor);
            if changed {
                event.editor.needs_redraw = true;
            }
        }
        Ok(())
    });

    register_hook!(move |event: &mut DocumentDidChange<'_>| {
        if event.ghost_transaction {
            return Ok(());
        }
        let Some(path) = event.doc.path().cloned() else {
            return Ok(());
        };
        let _ = crate::teamtype::send_edit(&path, event.old_text, event.changes);
        Ok(())
    });

    register_hook!(move |event: &mut SelectionDidChange<'_>| {
        let Some(path) = event.doc.path().cloned() else {
            return Ok(());
        };
        let text = event.doc.text();
        let selection = event.doc.selection(event.view);
        let _ = crate::teamtype::send_cursor(&path, text, selection);
        Ok(())
    });

    register_hook!(move |event: &mut DocumentDidClose<'_>| {
        if let Some(path) = event.doc.path().cloned() {
            let _ = crate::teamtype::close_document(event.editor, &path);
        }
        Ok(())
    });
}
