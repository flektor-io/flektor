use std::fs::{self, File, ReadDir};
use std::io::Error as IoError;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

use hex::encode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CacheInput {
    Path { path: String },
    Bytes { bytes: Vec<u8> },
}

impl CacheInput {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Path { path } if path.trim().is_empty() || path.contains('\0') => {
                Err("CACHE input path is required and must not contain NUL bytes".into())
            }
            Self::Path { .. } | Self::Bytes { .. } => Ok(()),
        }
    }
}

#[derive(Clone, Debug)]
struct FingerprintEntry {
    label: String,
    digest: Vec<u8>,
}

pub struct ContentFingerprinter;

impl ContentFingerprinter {
    /// Computes a deterministic SHA-256 fingerprint for a non-empty set of cache inputs.
    ///
    /// File and directory inputs are read from the filesystem; byte inputs are hashed directly.
    /// Input traversal order and filesystem modification times do not affect the result. Paths
    /// must resolve to regular files or directories and may not be symbolic links.
    ///
    /// The returned value is namespaced with `FLEKTOR.CACHE.CONTENT.v1` and prefixed with
    /// `sha256:`. Each content digest is paired with a normalized label, then sorted and encoded
    /// with explicit lengths before the root digest is computed. This keeps directory traversal
    /// deterministic and prevents concatenation boundaries from becoming ambiguous.
    ///
    /// # Errors
    ///
    /// Returns an error when `inputs` is empty, a path is invalid or unsupported, a symbolic link
    /// is encountered, or a file or directory cannot be read.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_sdk::flektor_cache::{CacheInput, ContentFingerprinter};
    ///
    /// // Arrange
    /// let inputs = [CacheInput::Bytes {
    ///     bytes: b"workflow input".to_vec(),
    /// }];
    /// // Act
    /// let fingerprint = ContentFingerprinter::fingerprint(&inputs)?;
    ///
    /// // Assert
    /// assert!(fingerprint.starts_with("sha256:"));
    /// # Ok::<(), String>(())
    /// ```
    pub fn fingerprint(inputs: &[CacheInput]) -> Result<String, String> {
        if inputs.is_empty() {
            return Err("CACHE inputs must not be empty".into());
        }
        let mut entries = Vec::new();
        for input in inputs {
            input.validate()?;
            match input {
                CacheInput::Path { path } => collect_path(Path::new(path), path, &mut entries)?,
                CacheInput::Bytes { bytes } => {
                    let digest = Sha256::digest(bytes).to_vec();
                    entries.push(FingerprintEntry {
                        label: format!("bytes/{}", encode(&digest)),
                        digest,
                    });
                }
            }
        }
        // Canonicalize the multiset of content and labels independently of input order or the
        // order returned by the filesystem.
        entries.sort_by(|left, right| {
            left.label
                .cmp(&right.label)
                .then_with(|| left.digest.cmp(&right.digest))
        });
        let mut root = Sha256::new();
        root.update(b"FLEKTOR.CACHE.CONTENT.v1");
        for entry in entries {
            // Length-prefix every field so neighboring labels and digests cannot collide by
            // producing the same concatenated byte stream.
            root.update((entry.label.len() as u64).to_be_bytes());
            root.update(entry.label.as_bytes());
            root.update((entry.digest.len() as u64).to_be_bytes());
            root.update(entry.digest);
        }
        Ok(format!("sha256:{}", encode(root.finalize())))
    }
}

fn collect_path(
    path: &Path,
    label: &str,
    entries: &mut Vec<FingerprintEntry>,
) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path).map_err(|error| format_input_error(path, &error))?;
    if metadata.file_type().is_symlink() {
        return Err(format!("CACHE input path `{label}` must not be a symlink"));
    }
    if metadata.is_file() {
        entries.push(FingerprintEntry {
            label: normalize_label(label),
            digest: hash_file(path)?,
        });
        return Ok(());
    }
    if metadata.is_dir() {
        let mut children = read_children(path)?;
        children.sort_by(|left, right| left.0.cmp(&right.0));
        for (name, child) in children {
            collect_path(&child, &format!("{label}/{name}"), entries)?;
        }
        return Ok(());
    }
    Err(format!(
        "CACHE input path `{label}` is not a regular file or directory"
    ))
}

fn read_children(path: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let entries: ReadDir = fs::read_dir(path).map_err(|error| format_input_error(path, &error))?;
    entries
        .map(|entry| {
            let entry = entry.map_err(|error| format_input_error(path, &error))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            Ok((name, entry.path()))
        })
        .collect()
}

fn hash_file(path: &Path) -> Result<Vec<u8>, String> {
    let file = File::open(path).map_err(|error| format_input_error(path, &error))?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = reader
            .read(&mut buffer)
            .map_err(|error| format_input_error(path, &error))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().to_vec())
}

fn normalize_label(label: &str) -> String {
    label.replace('\\', "/")
}

fn format_input_error(path: &Path, error: &IoError) -> String {
    format!(
        "CACHE input `{}` could not be read: {error}",
        path.display()
    )
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir as EnvTempDir;
    use std::fs::{self, FileTimes, OpenOptions};
    use std::io::ErrorKind;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, UNIX_EPOCH};

    use super::normalize_label;
    use crate::cache::fingerprint::{CacheInput, ContentFingerprinter};

    static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

    fn temporary_directory() -> PathBuf {
        loop {
            let suffix = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = EnvTempDir().join(format!("flektor-cache-{suffix}"));
            match fs::create_dir(&path) {
                Ok(()) => return path,
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create temporary directory: {error}"),
            }
        }
    }

    #[test]
    fn identical_bytes_have_the_same_fingerprint_independent_of_input_order() {
        // Arrange
        let first = vec![
            CacheInput::Bytes {
                bytes: b"alpha".to_vec(),
            },
            CacheInput::Bytes {
                bytes: b"beta".to_vec(),
            },
        ];
        let second = vec![
            CacheInput::Bytes {
                bytes: b"beta".to_vec(),
            },
            CacheInput::Bytes {
                bytes: b"alpha".to_vec(),
            },
        ];

        // Act
        let fingerprints = [
            ContentFingerprinter::fingerprint(&first).expect("fingerprint"),
            ContentFingerprinter::fingerprint(&second).expect("fingerprint"),
        ];

        // Assert
        assert_eq!(fingerprints[0], fingerprints[1]);
    }

    #[test]
    fn changing_one_byte_changes_only_the_content_fingerprint() {
        // Arrange
        let first = [CacheInput::Bytes {
            bytes: b"before".to_vec(),
        }];
        let second = [CacheInput::Bytes {
            bytes: b"after".to_vec(),
        }];

        // Act
        let fingerprints = [
            ContentFingerprinter::fingerprint(&first).expect("fingerprint"),
            ContentFingerprinter::fingerprint(&second).expect("fingerprint"),
        ];

        // Assert
        assert_ne!(fingerprints[0], fingerprints[1]);
    }

    #[test]
    fn file_fingerprint_ignores_mtime_and_hashes_directories_deterministically() {
        // Arrange
        let directory = temporary_directory();
        let nested = directory.join("nested");
        fs::create_dir(&nested).expect("create nested directory");
        let file = nested.join("value.txt");
        fs::write(&file, b"payload").expect("write fixture");
        let input = [CacheInput::Path {
            path: directory.to_string_lossy().into_owned(),
        }];

        // Act
        let fingerprint = ContentFingerprinter::fingerprint(&input).expect("fingerprint");
        OpenOptions::new()
            .write(true)
            .open(&file)
            .expect("open fixture")
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(1)))
            .expect("set mtime");
        let rewritten_fingerprint = ContentFingerprinter::fingerprint(&input).expect("fingerprint");

        // Assert
        assert_eq!(fingerprint, rewritten_fingerprint);
        fs::remove_dir_all(directory).expect("remove temporary directory");
    }

    #[test]
    fn rejects_empty_inputs_invalid_paths_and_missing_files() {
        // Arrange
        let empty_path = CacheInput::Path { path: "  ".into() };
        let nul_path = CacheInput::Path {
            path: "bad\0path".into(),
        };
        let empty_bytes = CacheInput::Bytes { bytes: vec![] };
        let directory = temporary_directory();
        let missing = directory.join("missing.txt");
        let input = [CacheInput::Path {
            path: missing.to_string_lossy().into_owned(),
        }];

        // Act
        let empty_result = ContentFingerprinter::fingerprint(&[]);
        let empty_path_result = empty_path.validate();
        let nul_path_result = nul_path.validate();
        let empty_bytes_result = empty_bytes.validate();
        let missing_file_result = ContentFingerprinter::fingerprint(&input);

        // Assert
        assert!(empty_result.is_err());
        assert!(empty_path_result.is_err());
        assert!(nul_path_result.is_err());
        assert!(empty_bytes_result.is_ok());
        assert!(missing_file_result.is_err());
        fs::remove_dir_all(directory).expect("remove temporary directory");
    }

    #[test]
    fn hashes_regular_files_larger_than_the_read_buffer() {
        // Arrange
        let directory = temporary_directory();
        let file = directory.join("large.bin");
        fs::write(&file, vec![42_u8; 128 * 1024]).expect("write large fixture");
        let input = [CacheInput::Path {
            path: file.to_string_lossy().into_owned(),
        }];

        // Act
        let fingerprint = ContentFingerprinter::fingerprint(&input).expect("fingerprint");

        // Assert
        assert!(fingerprint.starts_with("sha256:"));
        fs::remove_dir_all(directory).expect("remove temporary directory");
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symbolic_links_and_non_regular_files() {
        // Arrange
        let directory = temporary_directory();
        let target = directory.join("target.txt");
        let link = directory.join("link.txt");
        fs::write(&target, b"payload").expect("write target");
        symlink(&target, &link).expect("create symlink");
        let link_input = [CacheInput::Path {
            path: link.to_string_lossy().into_owned(),
        }];
        let device_input = [CacheInput::Path {
            path: "/dev/null".into(),
        }];

        // Act
        let link_result = ContentFingerprinter::fingerprint(&link_input);
        let device_result = ContentFingerprinter::fingerprint(&device_input);

        // Assert
        assert!(link_result.is_err());
        assert!(device_result.is_err());
        fs::remove_dir_all(directory).expect("remove temporary directory");
    }

    #[test]
    fn normalizes_windows_separators_in_labels() {
        // Act
        let label = normalize_label("root\\nested\\file");

        // Assert
        assert_eq!(label, "root/nested/file");
    }
}
