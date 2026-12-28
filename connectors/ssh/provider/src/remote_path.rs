/// An absolute path on the SSH server.
///
/// SFTP paths use `/` on every server, so the platform of the Host must not decide how they are parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RemotePath(String);

impl RemotePath {
    /// Accepts an absolute path without parent components and removes redundant separators.
    pub(crate) fn parse(value: &str) -> Option<Self> {
        if !Self::is_absolute(value) || value.contains('\0') {
            return None;
        }
        let mut normalized = String::with_capacity(value.len());
        for component in value.split('/') {
            match component {
                "" | "." => {}
                ".." => return None,
                name => {
                    normalized.push('/');
                    normalized.push_str(name);
                }
            }
        }
        if normalized.is_empty() {
            normalized.push('/');
        }
        Some(Self(normalized))
    }

    pub(crate) fn is_absolute(value: &str) -> bool {
        value.starts_with('/')
    }

    pub(crate) fn parent(&self) -> Option<&str> {
        self.split().map(|(parent, _)| parent)
    }

    pub(crate) fn file_name(&self) -> Option<&str> {
        self.split().map(|(_, name)| name)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn into_string(self) -> String {
        self.0
    }

    fn split(&self) -> Option<(&str, &str)> {
        let (parent, name) = self.0.rsplit_once('/')?;
        if name.is_empty() {
            return None;
        }
        Some((if parent.is_empty() { "/" } else { parent }, name))
    }
}

#[cfg(test)]
mod tests {
    use super::RemotePath;

    #[test]
    fn remote_paths_follow_server_syntax_on_every_host_platform() {
        // Arrange
        let accepted = [
            ("/", "/"),
            ("//", "/"),
            ("/srv/ssh", "/srv/ssh"),
            ("/srv//ssh/./file/", "/srv/ssh/file"),
            ("/C:/data", "/C:/data"),
        ];
        let rejected = [
            "",
            "srv/ssh",
            "./srv",
            "C:\\data",
            "/srv/../outside",
            "/srv/..",
            "/srv\0",
        ];

        // Act
        let parsed =
            accepted.map(|(value, _)| RemotePath::parse(value).map(RemotePath::into_string));
        let refused = rejected.map(RemotePath::parse);

        // Assert
        assert_eq!(
            parsed,
            accepted.map(|(_, expected)| Some(expected.to_owned()))
        );
        assert!(refused.iter().all(Option::is_none));
    }

    #[test]
    fn remote_paths_split_into_parent_and_file_name() {
        // Arrange
        let nested = RemotePath::parse("/srv/ssh/file").expect("nested path");
        let top_level = RemotePath::parse("/file").expect("top-level path");
        let root = RemotePath::parse("/").expect("root path");

        // Act
        let parts = [&nested, &top_level, &root].map(|path| (path.parent(), path.file_name()));

        // Assert
        assert_eq!(
            parts,
            [
                (Some("/srv/ssh"), Some("file")),
                (Some("/"), Some("file")),
                (None, None),
            ]
        );
    }
}
