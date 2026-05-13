use helix_core::{ChangeSet, Rope, Selection, Transaction};
use helix_lsp::{
    lsp,
    util::{generate_transaction_from_edits, pos_to_lsp_pos},
    OffsetEncoding,
};

use crate::protocol::{Delta, DeltaEntry};

pub fn changeset_to_delta(old_text: &Rope, changes: &ChangeSet) -> Delta {
    changes
        .changes_iter()
        .map(|(start, end, replacement)| DeltaEntry {
            range: lsp::Range {
                start: pos_to_lsp_pos(old_text, start, OffsetEncoding::Utf32),
                end: pos_to_lsp_pos(old_text, end, OffsetEncoding::Utf32),
            },
            replacement: replacement.map_or_else(String::new, |value| value.to_string()),
        })
        .collect()
}

pub fn delta_to_transaction(doc: &Rope, delta: &Delta) -> Transaction {
    let edits = delta
        .iter()
        .map(|entry| lsp::TextEdit {
            range: entry.range,
            new_text: entry.replacement.clone(),
        })
        .collect();
    generate_transaction_from_edits(doc, edits, OffsetEncoding::Utf32)
}

pub fn selection_to_ranges(doc: &Rope, selection: &Selection) -> Vec<lsp::Range> {
    selection
        .ranges()
        .iter()
        .map(|range| lsp::Range {
            start: pos_to_lsp_pos(doc, range.anchor, OffsetEncoding::Utf32),
            end: pos_to_lsp_pos(doc, range.head, OffsetEncoding::Utf32),
        })
        .collect()
}
