pub mod client;
pub mod convert;
pub mod protocol;
pub mod state;

pub use client::{IncomingNotification, TeamtypeClient};
pub use state::{RemoteCursor, TeamtypeFileState};

use std::path::{Path, PathBuf};

pub fn find_teamtype_root(path: &Path) -> Option<PathBuf> {
    path.ancestors()
        .find(|ancestor| ancestor.join(".teamtype").is_dir())
        .map(Path::to_path_buf)
}

/// A notification from Teamtype along with the root directory it came from
#[derive(Debug, Clone)]
pub struct InputEvent {
    pub root: PathBuf,
    pub notification: IncomingNotification,
}
