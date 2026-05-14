use helix_lsp::lsp;

#[derive(Debug, Clone, Default)]
pub struct TeamtypeFileState {
    pub editor_revision: u64,
    pub daemon_revision: u64,
}

#[derive(Debug, Clone)]
pub struct RemoteCursor {
    pub user_id: String,
    pub name: Option<String>,
    pub uri: String,
    pub ranges: Vec<lsp::Range>,
}
