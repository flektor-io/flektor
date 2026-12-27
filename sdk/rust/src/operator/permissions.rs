#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Network access rule for an operator package.
pub struct PermissionRule {
    #[serde(default = "default_permission_mode")]
    /// Access mode, such as `deny` or an explicitly configured allow mode.
    pub mode: String,
    #[serde(default)]
    /// Host or resource entries permitted by the selected mode.
    pub allowlist: Vec<String>,
}

impl Default for PermissionRule {
    fn default() -> Self {
        Self {
            mode: default_permission_mode(),
            allowlist: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Secret, network, and filesystem permissions requested by an operator.
pub struct OperatorPermissions {
    #[serde(default)]
    /// Secret references the operator may access.
    pub secrets: Vec<String>,
    #[serde(default)]
    /// Network destinations available to the operator.
    pub network: PermissionRule,
    #[serde(default)]
    /// Filesystem paths available to the operator.
    pub filesystem: FilesystemPermissions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
/// Read and write path permissions for an operator filesystem.
pub struct FilesystemPermissions {
    #[serde(default = "default_permission_mode")]
    /// Default filesystem access mode.
    pub mode: String,
    #[serde(default)]
    /// Paths the operator may read.
    pub read: Vec<String>,
    #[serde(default)]
    /// Paths the operator may write.
    pub write: Vec<String>,
}

impl Default for FilesystemPermissions {
    fn default() -> Self {
        Self {
            mode: default_permission_mode(),
            read: Vec::new(),
            write: Vec::new(),
        }
    }
}

fn default_permission_mode() -> String {
    "deny".into()
}
