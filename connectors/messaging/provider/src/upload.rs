use std::sync::Arc;

use flektor_plugin_sdk::{StreamingArtifactStore, UploadSession};
use tokio::runtime::Handle;

/// Aborts a staged artifact upload unless it completed.
pub(super) struct UploadGuard {
    store: Arc<dyn StreamingArtifactStore>,
    session: UploadSession,
    armed: bool,
}

impl UploadGuard {
    pub(super) fn new(store: Arc<dyn StreamingArtifactStore>, session: UploadSession) -> Self {
        Self {
            store,
            session,
            armed: true,
        }
    }

    pub(super) fn session(&self) -> &UploadSession {
        &self.session
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }

    pub(super) async fn abort(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = self.store.abort_upload(&self.session).await;
        }
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        let store = Arc::clone(&self.store);
        let session = self.session.clone();
        runtime.spawn(async move {
            let _ = store.abort_upload(&session).await;
        });
    }
}
