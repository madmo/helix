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

        // Use block_in_place for now - async operations are handled in the main loop
        if let Err(error) = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(
                crate::teamtype::open_document(event.editor, &path, content, &command)
            )
        }) {
            event.editor.set_warning(format!("Teamtype open failed: {error}"));
        }
        // Remove poll_all call since we now poll in the main event loop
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
            // Use block_in_place for now - async operations are handled in the main loop
            let _ = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(
                    crate::teamtype::close_document(event.editor, &path)
                )
            });
        }
        Ok(())
    });
}
