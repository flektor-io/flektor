//! File-backed secret provider for local Flektor hosts.
//!
//! Secret names are validated as single path components and each read opens the selected file
//! without following a final symbolic link. Permission checks are performed against metadata from
//! that opened descriptor, avoiding a separate path check followed by a potentially redirected
//! read. Rotation uses the sibling `<name>.next` file and exposes only secret references.
//!
//! # Security boundary
//!
//! This provider does not resolve arbitrary paths or serialize secret contents. On platforms
//! without a supported no-follow open primitive, reads fail closed.

use std::fs::Metadata;
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(windows)]
use std::os::windows::fs::MetadataExt;
use std::path::{Path, PathBuf};
use tokio::fs::File as FsFile;
use tokio::fs::OpenOptions as FsOpenOptions;

use async_trait::async_trait;
use flektor_contracts::ports::{
    RotationWindow, SecretError, SecretProvider, SecretRef, SecretString,
};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const DEFAULT_SECRET_FILE_MAX_BYTES: usize = 65_536;
pub const MAX_CONFIGURED_SECRET_FILE_BYTES: usize = 1_048_576;

pub struct FileSecretProvider {
    root: PathBuf,
    max_bytes: usize,
}

impl FileSecretProvider {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            max_bytes: DEFAULT_SECRET_FILE_MAX_BYTES,
        }
    }

    pub fn with_max_bytes(mut self, max_bytes: usize) -> Result<Self, SecretError> {
        if max_bytes == 0 || max_bytes > MAX_CONFIGURED_SECRET_FILE_BYTES {
            return Err(SecretError::InvalidFormat(
                "secret file byte limit is out of range".into(),
            ));
        }
        self.max_bytes = max_bytes;
        Ok(self)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn path(&self, name: &str) -> Result<PathBuf, SecretError> {
        validate_name(name)?;
        Ok(self.root.join(name))
    }

    async fn read_secret(&self, name: &str) -> Result<SecretString, SecretError> {
        let file = self.open_file(name).await?;
        // Inspect the opened handle, not the path: a path-based stat followed by a separate read
        // permits a symlink swap between the permission check and the secret read.
        let metadata = file
            .metadata()
            .await
            .map_err(|_| SecretError::Provider("secret file is unavailable".into()))?;
        validate_regular_file(&metadata)?;
        validate_permissions(&metadata)?;
        let bytes = read_secret_bytes(file, self.max_bytes).await?;
        let text = String::from_utf8(bytes)
            .map_err(|_| SecretError::InvalidFormat("secret file is not UTF-8".into()))?;
        let text = text.trim_end_matches(&['\r', '\n'][..]);
        if text.is_empty() {
            return Err(SecretError::InvalidFormat("secret file is empty".into()));
        }
        Ok(SecretString::new(text))
    }

    async fn present(&self, name: &str) -> Result<bool, SecretError> {
        match self.open_file(name).await {
            Ok(file) => {
                let metadata = file
                    .metadata()
                    .await
                    .map_err(|_| SecretError::Provider("secret file is unavailable".into()))?;
                validate_regular_file(&metadata)?;
                validate_permissions(&metadata)?;
                Ok(true)
            }
            Err(SecretError::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn open_file(&self, name: &str) -> Result<FsFile, SecretError> {
        let path = self.path(name)?;
        let mut options = FsOpenOptions::new();
        options.read(true);

        #[cfg(unix)]
        {
            #[cfg(target_os = "linux")]
            const NOFOLLOW: i32 = libc::O_NOFOLLOW;
            #[cfg(any(
                target_os = "macos",
                target_os = "freebsd",
                target_os = "openbsd",
                target_os = "dragonfly"
            ))]
            const NOFOLLOW: i32 = 0x0000_0100;
            #[cfg(target_os = "netbsd")]
            const NOFOLLOW: i32 = 0x0000_0200;
            #[cfg(not(any(
                target_os = "linux",
                target_os = "macos",
                target_os = "freebsd",
                target_os = "openbsd",
                target_os = "dragonfly",
                target_os = "netbsd"
            )))]
            {
                return Err(SecretError::Provider(
                    "secure secret file access is unsupported on this platform".into(),
                ));
            }
            #[cfg(any(
                target_os = "linux",
                target_os = "macos",
                target_os = "freebsd",
                target_os = "openbsd",
                target_os = "dragonfly",
                target_os = "netbsd"
            ))]
            options.custom_flags(NOFOLLOW);
        }
        #[cfg(windows)]
        {
            // FILE_FLAG_OPEN_REPARSE_POINT opens the reparse point itself. Metadata validation
            // below then rejects it instead of following a symbolic link or junction.
            const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
            options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = options;
            return Err(SecretError::Provider(
                "secure secret file access is unsupported on this platform".into(),
            ));
        }

        options.open(path).await.map_err(|error| {
            if error.kind() == ErrorKind::NotFound {
                SecretError::NotFound(name.into())
            } else {
                SecretError::Provider("secret file is unavailable".into())
            }
        })
    }
}

async fn read_secret_bytes<R>(reader: R, max_bytes: usize) -> Result<Vec<u8>, SecretError>
where
    R: AsyncRead + Unpin,
{
    let mut bytes = Vec::new();
    reader
        .take((max_bytes + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| SecretError::Provider("secret file is unavailable".into()))?;
    if bytes.len() > max_bytes {
        return Err(SecretError::LimitExceeded {
            limit: "secret_file_bytes".into(),
            measured: bytes.len(),
            max: max_bytes,
        });
    }
    Ok(bytes)
}

#[async_trait]
impl SecretProvider for FileSecretProvider {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        self.read_secret(name).await
    }

    async fn rotation(&self, name: &str) -> Option<RotationWindow> {
        if validate_name(name).is_err() || !self.present(name).await.ok()? {
            return None;
        }
        let next_name = format!("{name}.next");
        let next = self
            .present(&next_name)
            .await
            .ok()
            .filter(|present| *present)
            .map(|_| SecretRef::new(format!("file:{next_name}")));
        Some(RotationWindow::new(
            SecretRef::new(format!("file:{name}")),
            next,
        ))
    }
}

fn validate_name(name: &str) -> Result<(), SecretError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(SecretError::InvalidFormat(
            "secret name must use only letters, digits, '.', '-' or '_'".into(),
        ));
    }
    Ok(())
}

fn validate_permissions(metadata: &Metadata) -> Result<(), SecretError> {
    #[cfg(unix)]
    {
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(SecretError::InvalidFormat(
                "secret file permissions are too broad".into(),
            ));
        }
    }
    let _ = metadata;
    Ok(())
}

fn validate_regular_file(metadata: &Metadata) -> Result<(), SecretError> {
    let is_regular_file = metadata.is_file();
    #[cfg(windows)]
    let is_regular_file = {
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;
        is_regular_file && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
    };
    if !is_regular_file {
        return Err(SecretError::InvalidFormat(
            "secret path must refer to a regular file".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::io;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};
    #[cfg(windows)]
    use std::os::windows::fs::symlink_file as symlink;
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::process::id as ProcessId;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::io::AsyncRead as IoAsyncRead;

    use flektor_contracts::ports::{SecretError, SecretProvider};
    use tokio::io::ReadBuf;

    use super::{
        DEFAULT_SECRET_FILE_MAX_BYTES, FileSecretProvider, MAX_CONFIGURED_SECRET_FILE_BYTES,
        read_secret_bytes,
    };

    struct GrowingReader {
        initial_remaining: usize,
        growth_remaining: usize,
        bytes_read: usize,
    }

    impl GrowingReader {
        fn new(initial_bytes: usize, bytes_added_during_read: usize) -> Self {
            Self {
                initial_remaining: initial_bytes,
                growth_remaining: bytes_added_during_read,
                bytes_read: 0,
            }
        }

        fn remaining(&self) -> usize {
            self.initial_remaining + self.growth_remaining
        }
    }

    impl IoAsyncRead for GrowingReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            output: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            const CHUNK: [u8; 16 * 1024] = [b'x'; 16 * 1024];

            let this = self.get_mut();
            let (remaining, initial) = if this.initial_remaining > 0 {
                (&mut this.initial_remaining, true)
            } else {
                (&mut this.growth_remaining, false)
            };
            let count = (*remaining).min(output.remaining()).min(CHUNK.len());
            if count > 0 {
                output.put_slice(&CHUNK[..count]);
                *remaining -= count;
                this.bytes_read += count;
            }
            if initial && this.initial_remaining == 0 && count == 0 {
                return Poll::Ready(Ok(()));
            }
            Poll::Ready(Ok(()))
        }
    }

    struct SymbolicLink;

    impl SymbolicLink {
        #[cfg(any(unix, windows))]
        fn create(target: &Path, link: &Path) -> io::Result<()> {
            symlink(target, link)
        }

        #[cfg(not(any(unix, windows)))]
        fn create(_target: &Path, _link: &Path) -> io::Result<()> {
            Ok(())
        }
    }

    fn test_root() -> PathBuf {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        EnvTempDir().join(format!("flektor-secret-file-{}-{suffix}-{id}", ProcessId(),))
    }

    fn restrict(_path: &Path) {
        #[cfg(unix)]
        {
            let mut permissions = fs::metadata(_path).expect("metadata").permissions();
            permissions.set_mode(0o600);
            fs::set_permissions(_path, permissions).expect("permissions");
        }
    }

    #[tokio::test]
    async fn resolves_file_secret_and_rejects_traversal_or_empty_content() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        fs::write(root.join("API_KEY"), "file-value\n").expect("secret");
        restrict(&root.join("API_KEY"));
        fs::write(root.join("EMPTY"), "\n").expect("empty");
        restrict(&root.join("EMPTY"));
        let provider = FileSecretProvider::new(&root);

        // Act
        let resolved = provider.resolve("API_KEY").await.expect("secret");
        let traversal = provider.resolve("../API_KEY").await;
        let empty = provider.resolve("EMPTY").await;
        let missing = provider.resolve("MISSING").await;

        // Assert
        assert_eq!(resolved.expose(), "file-value");
        assert!(matches!(traversal, Err(SecretError::InvalidFormat(_))));
        assert!(matches!(empty, Err(SecretError::InvalidFormat(_))));
        assert!(matches!(missing, Err(SecretError::NotFound(_))));
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn rotation_discovers_next_file_without_reading_its_value() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        fs::write(root.join("API_KEY"), "current-value").expect("current");
        fs::write(root.join("API_KEY.next"), "next-value").expect("next");
        restrict(&root.join("API_KEY"));
        restrict(&root.join("API_KEY.next"));
        let provider = FileSecretProvider::new(&root);

        // Act
        let rotation = provider.rotation("API_KEY").await.expect("rotation");
        let encoded = serde_json::to_string(&rotation).expect("rotation serialization");

        // Assert
        assert_eq!(rotation.current.reference, "file:API_KEY");
        assert_eq!(rotation.next.expect("next").reference, "file:API_KEY.next");
        assert!(!encoded.contains("current-value"));
        assert!(!encoded.contains("next-value"));
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn file_secret_rotation_applies_to_next_attempt_and_not_to_inflight() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let active_path = root.join("API_KEY");
        let replacement_path = root.join("API_KEY.replacement");
        fs::write(&active_path, "previous-secret").expect("active secret");
        fs::write(&replacement_path, "rotated-secret").expect("replacement secret");
        restrict(&active_path);
        restrict(&replacement_path);
        let provider = FileSecretProvider::new(&root);
        let in_flight_value = provider.resolve("API_KEY").await.expect("in-flight value");

        // Act
        fs::rename(&replacement_path, &active_path).expect("atomic replacement");
        let next_attempt_value = provider
            .resolve("API_KEY")
            .await
            .expect("next attempt value");

        // Assert
        assert_eq!(in_flight_value.expose(), "previous-secret");
        assert_eq!(next_attempt_value.expose(), "rotated-secret");
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn errors_do_not_echo_secret_contents() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        fs::write(root.join("BAD"), [0xff, 0xfe]).expect("bad");
        restrict(&root.join("BAD"));
        let provider = FileSecretProvider::new(&root);

        // Act
        let error = provider.resolve("BAD").await.expect_err("invalid UTF-8");

        // Assert
        assert_eq!(
            error,
            SecretError::InvalidFormat("secret file is not UTF-8".into())
        );
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn resolves_a_file_at_the_documented_byte_limit() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let path = root.join("MAXIMUM");
        fs::write(&path, vec![b'x'; DEFAULT_SECRET_FILE_MAX_BYTES]).expect("maximum-size secret");
        restrict(&path);
        let provider = FileSecretProvider::new(&root);

        // Act
        let secret = provider.resolve("MAXIMUM").await.expect("secret at limit");

        // Assert
        assert_eq!(secret.expose().len(), DEFAULT_SECRET_FILE_MAX_BYTES);
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn rejects_a_file_one_byte_over_the_limit_without_echoing_contents() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let path = root.join("OVERSIZED");
        let marker = "file-secret-marker";
        let mut contents = vec![b'x'; DEFAULT_SECRET_FILE_MAX_BYTES + 1];
        contents[..marker.len()].copy_from_slice(marker.as_bytes());
        fs::write(&path, contents).expect("oversized secret");
        restrict(&path);
        let provider = FileSecretProvider::new(&root);

        // Act
        let error = provider
            .resolve("OVERSIZED")
            .await
            .expect_err("oversized secret must be rejected");
        let display = error.to_string();
        let debug = format!("{error:?}");

        // Assert
        assert!(matches!(
            error,
            SecretError::LimitExceeded {
                limit,
                measured,
                max,
            } if limit == "secret_file_bytes"
                && measured == DEFAULT_SECRET_FILE_MAX_BYTES + 1
                && max == DEFAULT_SECRET_FILE_MAX_BYTES
        ));
        assert!(!display.contains(marker));
        assert!(!debug.contains(marker));
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn rejects_growth_during_read_after_the_first_over_limit_byte() {
        // Arrange
        let added_bytes = 64 * 1024;
        let mut reader = GrowingReader::new(DEFAULT_SECRET_FILE_MAX_BYTES, added_bytes);

        // Act
        let error = read_secret_bytes(&mut reader, DEFAULT_SECRET_FILE_MAX_BYTES)
            .await
            .expect_err("growth beyond the limit must be rejected");

        // Assert
        assert!(matches!(error, SecretError::LimitExceeded { .. }));
        assert_eq!(reader.bytes_read, DEFAULT_SECRET_FILE_MAX_BYTES + 1);
        assert_eq!(reader.growth_remaining, added_bytes - 1);
    }

    #[tokio::test]
    async fn oversized_reader_is_not_consumed_to_eof() {
        // Arrange
        let mut reader = GrowingReader::new(DEFAULT_SECRET_FILE_MAX_BYTES + 64 * 1024, 0);

        // Act
        let error = read_secret_bytes(&mut reader, DEFAULT_SECRET_FILE_MAX_BYTES)
            .await
            .expect_err("oversized content must be rejected");

        // Assert
        assert!(matches!(error, SecretError::LimitExceeded { .. }));
        assert_eq!(reader.bytes_read, DEFAULT_SECRET_FILE_MAX_BYTES + 1);
        assert_eq!(reader.remaining(), 64 * 1024 - 1);
    }

    #[tokio::test]
    async fn invalid_utf8_at_the_file_limit_is_rejected_without_content() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let path = root.join("INVALID_UTF8");
        let mut contents = vec![b'x'; DEFAULT_SECRET_FILE_MAX_BYTES];
        contents[DEFAULT_SECRET_FILE_MAX_BYTES - 1] = 0xff;
        fs::write(&path, contents).expect("invalid UTF-8 secret");
        restrict(&path);
        let provider = FileSecretProvider::new(&root);

        // Act
        let error = provider
            .resolve("INVALID_UTF8")
            .await
            .expect_err("invalid UTF-8 must be rejected");

        // Assert
        assert_eq!(
            error,
            SecretError::InvalidFormat("secret file is not UTF-8".into())
        );
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn configured_file_limit_is_enforced_and_cannot_exceed_the_registry_ceiling() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let path = root.join("CONFIGURED");
        fs::write(&path, "12345").expect("secret");
        restrict(&path);
        let provider = FileSecretProvider::new(&root)
            .with_max_bytes(4)
            .expect("configured value within the registry bounds");

        // Act
        let error = provider
            .resolve("CONFIGURED")
            .await
            .expect_err("configured maximum must be enforced");
        let invalid =
            FileSecretProvider::new(&root).with_max_bytes(MAX_CONFIGURED_SECRET_FILE_BYTES + 1);

        // Assert
        assert!(matches!(
            error,
            SecretError::LimitExceeded {
                measured: 5,
                max: 4,
                ..
            }
        ));
        assert!(invalid.is_err());
        fs::remove_dir_all(&root).expect("cleanup");
    }

    #[tokio::test]
    async fn file_secret_provider_rejects_symlinked_secret_where_supported_and_fails_closed_elsewhere()
     {
        // Arrange
        let root = test_root();
        fs::create_dir_all(&root).expect("root");
        let target = root.join("target-secret");
        fs::write(&target, "secret-value").expect("target");
        restrict(&target);
        let outside = test_root();
        fs::write(&outside, "outside-secret").expect("outside target");
        restrict(&outside);
        let inside_link = root.join("INSIDE_LINK");
        let outside_link = root.join("OUTSIDE_LINK");
        let provider = FileSecretProvider::new(&root);

        // Act
        let linked = SymbolicLink::create(&target, &inside_link)
            .and_then(|()| SymbolicLink::create(&outside, &outside_link));
        let inside = provider.resolve("INSIDE_LINK").await;
        let outside_result = provider.resolve("OUTSIDE_LINK").await;
        let rotation = provider.rotation("INSIDE_LINK").await;

        // Assert
        assert!(
            linked.is_ok(),
            "the platform must allow creating the test links: {linked:?}"
        );
        assert!(inside.is_err());
        assert!(outside_result.is_err());
        assert_eq!(rotation, None);
        fs::remove_dir_all(&root).expect("cleanup root");
        fs::remove_file(outside).expect("cleanup outside");
    }

    #[tokio::test]
    async fn file_secret_provider_rejects_a_directory_in_place_of_a_secret() {
        // Arrange
        let root = test_root();
        fs::create_dir_all(root.join("NOT_A_FILE")).expect("directory");
        let provider = FileSecretProvider::new(&root);

        // Act
        let resolved = provider.resolve("NOT_A_FILE").await;

        // Assert
        assert!(
            resolved.is_err(),
            "a directory must never resolve as a secret"
        );
        fs::remove_dir_all(&root).expect("cleanup");
    }
}
