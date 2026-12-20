use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::Path;
use tokio::net::UnixStream;

pub(super) fn socket_owner(path: &Path) -> io::Result<u32> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Unix endpoint is not a socket",
        ));
    }
    Ok(metadata.uid())
}

pub(super) fn check_peer_uid(stream: &UnixStream, expected_uid: u32) -> io::Result<()> {
    let credentials = stream.peer_cred()?;
    if credentials.uid() == expected_uid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Unix socket peer credentials do not match",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::check_peer_uid;
    use std::fs::metadata as FsMetadata;
    use std::os::unix::fs::MetadataExt;
    use tokio::net::UnixStream;

    #[tokio::test]
    async fn unix_peer_credentials_match_the_socket_owner() {
        let (client, server) = UnixStream::pair().expect("create Unix stream pair");
        let expected_uid = FsMetadata(".").expect("current directory metadata").uid();
        check_peer_uid(&server, expected_uid).expect("accept same-owner peer");
        assert!(check_peer_uid(&server, expected_uid.wrapping_add(1)).is_err());
        drop(client);
    }
}
