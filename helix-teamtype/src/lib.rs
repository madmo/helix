pub mod client;
pub mod convert;
pub mod protocol;
pub mod state;

pub use client::{ConnectionState, IncomingNotification, TeamtypeClient};
pub use state::{RemoteCursor, TeamtypeFileState};

use std::path::{Path, PathBuf};
use once_cell::sync::OnceCell;

static CLIENT_NOTIFICATIONS_NOTIFIER: OnceCell<fn()> = OnceCell::new();

pub fn set_client_notifications_notifier(notifier: fn()) {
    let _ = CLIENT_NOTIFICATIONS_NOTIFIER.set(notifier);
}

pub fn notify_client_has_notifications() {
    if let Some(notifier) = CLIENT_NOTIFICATIONS_NOTIFIER.get() {
        notifier();
    }
}

pub fn find_teamtype_root(path: &Path) -> Option<PathBuf> {
    path.ancestors()
        .find(|ancestor| ancestor.join(".teamtype").is_dir())
        .map(Path::to_path_buf)
}
