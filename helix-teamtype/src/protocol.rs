use helix_lsp::lsp;
use serde::{Deserialize, Serialize};

pub type DocumentUri = String;
pub type Delta = Vec<DeltaEntry>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaEntry {
    pub range: lsp::Range,
    pub replacement: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenParams {
    pub uri: DocumentUri,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloseParams {
    pub uri: DocumentUri,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditParams {
    pub uri: DocumentUri,
    pub revision: u64,
    pub delta: Delta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CursorParams {
    pub uri: DocumentUri,
    pub ranges: Vec<lsp::Range>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomingEditParams {
    pub uri: DocumentUri,
    pub revision: u64,
    pub delta: Delta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomingCursorParams {
    pub userid: String,
    pub name: Option<String>,
    pub uri: DocumentUri,
    pub ranges: Vec<lsp::Range>,
}
