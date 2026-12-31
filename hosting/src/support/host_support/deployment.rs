use std::collections::BTreeSet;
use std::error::Error as ErrorError;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};

const PROFILE_CATALOG: &str = include_str!("../../../resources/contracts/deployment-profiles.json");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentProfile {
    RemoteProductionEngine,
    LocalSingleNodeDevelopment,
    NativeSidecarProduction,
    NativeSidecarTrusted,
    DockerOciPackaging,
    ExternalProviderHost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostOs {
    Linux,
    Macos,
    Windows,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SidecarEnforcement {
    LinuxCgroupV2Landlock,
    TrustedNative,
    UnverifiedDevelopment,
    HostPolicy,
    BridgeConformance,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DeploymentError {
    CredentialReuse(&'static str),
    CredentialMissing(&'static str),
    ProductionSidecarUnavailable,
    TrustedNativeProfileMismatch,
    DevelopmentClaimedAsProduction,
}

impl Display for DeploymentError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::CredentialReuse(boundary) => {
                write!(formatter, "credential reused across {boundary} boundary")
            }
            Self::CredentialMissing(boundary) => {
                write!(formatter, "{boundary} credential is required")
            }
            Self::ProductionSidecarUnavailable => {
                write!(
                    formatter,
                    "native sidecar production requires Linux cgroups v2 and Landlock"
                )
            }
            Self::TrustedNativeProfileMismatch => write!(
                formatter,
                "trusted native enforcement requires the trusted native deployment profile"
            ),
            Self::DevelopmentClaimedAsProduction => {
                write!(
                    formatter,
                    "development plugin security cannot be used as a production profile"
                )
            }
        }
    }
}

impl ErrorError for DeploymentError {}

#[derive(Debug, PartialEq, Eq)]
pub struct HostCredentials {
    engine: String,
    bridge: String,
    plugin: String,
    provider: String,
    secrets: String,
}

impl HostCredentials {
    pub fn new(
        engine: impl Into<String>,
        bridge: impl Into<String>,
        plugin: impl Into<String>,
        provider: impl Into<String>,
        secrets: impl Into<String>,
    ) -> Result<Self, DeploymentError> {
        let credentials = Self {
            engine: engine.into(),
            bridge: bridge.into(),
            plugin: plugin.into(),
            provider: provider.into(),
            secrets: secrets.into(),
        };
        credentials.validate()?;
        Ok(credentials)
    }

    pub fn engine(&self) -> &str {
        &self.engine
    }

    pub fn bridge(&self) -> &str {
        &self.bridge
    }

    pub fn plugin(&self) -> &str {
        &self.plugin
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub fn secrets(&self) -> &str {
        &self.secrets
    }

    fn validate(&self) -> Result<(), DeploymentError> {
        let named = [
            ("engine", self.engine.as_str()),
            ("bridge", self.bridge.as_str()),
            ("plugin", self.plugin.as_str()),
            ("provider", self.provider.as_str()),
            ("secrets", self.secrets.as_str()),
        ];
        let mut seen = BTreeSet::new();
        for (boundary, value) in named {
            if value.trim().is_empty() {
                return Err(DeploymentError::CredentialMissing(boundary));
            }
            if !seen.insert(value) {
                return Err(DeploymentError::CredentialReuse(boundary));
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct DeploymentPlan {
    profile: DeploymentProfile,
    os: HostOs,
    enforcement: SidecarEnforcement,
    credentials: HostCredentials,
}

impl DeploymentPlan {
    pub fn new(
        profile: DeploymentProfile,
        os: HostOs,
        enforcement: SidecarEnforcement,
        credentials: HostCredentials,
    ) -> Result<Self, DeploymentError> {
        let plan = Self {
            profile,
            os,
            enforcement,
            credentials,
        };
        plan.validate()?;
        Ok(plan)
    }

    pub fn profile(&self) -> DeploymentProfile {
        self.profile
    }

    pub fn os(&self) -> HostOs {
        self.os
    }

    pub fn enforcement(&self) -> SidecarEnforcement {
        self.enforcement
    }

    pub fn credentials(&self) -> &HostCredentials {
        &self.credentials
    }

    pub fn development_only(&self) -> bool {
        matches!(self.profile, DeploymentProfile::LocalSingleNodeDevelopment)
    }

    fn validate(&self) -> Result<(), DeploymentError> {
        if !self.development_only() && self.enforcement == SidecarEnforcement::UnverifiedDevelopment
        {
            return Err(DeploymentError::DevelopmentClaimedAsProduction);
        }
        match self.profile {
            DeploymentProfile::NativeSidecarProduction
            | DeploymentProfile::RemoteProductionEngine => {
                if self.os != HostOs::Linux
                    || self.enforcement != SidecarEnforcement::LinuxCgroupV2Landlock
                {
                    return Err(DeploymentError::ProductionSidecarUnavailable);
                }
            }
            DeploymentProfile::LocalSingleNodeDevelopment => {
                if self.enforcement == SidecarEnforcement::LinuxCgroupV2Landlock
                    && self.os != HostOs::Linux
                {
                    return Err(DeploymentError::ProductionSidecarUnavailable);
                }
            }
            DeploymentProfile::NativeSidecarTrusted => {
                if self.enforcement != SidecarEnforcement::TrustedNative {
                    return Err(DeploymentError::TrustedNativeProfileMismatch);
                }
            }
            DeploymentProfile::DockerOciPackaging | DeploymentProfile::ExternalProviderHost => {}
        }
        Ok(())
    }
}

pub fn catalog_json() -> &'static str {
    PROFILE_CATALOG
}

pub fn catalog_profile_ids() -> Vec<&'static str> {
    PROFILE_CATALOG
        .split("\"id\": \"")
        .skip(1)
        .filter_map(|fragment| fragment.split('"').next())
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::host_support::deployment::{
        DeploymentError, DeploymentPlan, DeploymentProfile, HostCredentials, HostOs,
        SidecarEnforcement, catalog_json, catalog_profile_ids,
    };
    use std::error::Error as ErrorError;

    fn credentials() -> HostCredentials {
        HostCredentials::new(
            "engine-token",
            "bridge-token",
            "plugin-token",
            "provider-token",
            "secret-token",
        )
        .expect("distinct credentials")
    }

    #[test]
    fn production_native_sidecar_fails_closed_off_linux() {
        // Arrange
        let credentials = credentials();

        // Act
        let macos = DeploymentPlan::new(
            DeploymentProfile::NativeSidecarProduction,
            HostOs::Macos,
            SidecarEnforcement::LinuxCgroupV2Landlock,
            credentials,
        );

        // Assert
        assert_eq!(
            macos.expect_err("macos production"),
            DeploymentError::ProductionSidecarUnavailable
        );
    }

    #[test]
    fn production_rejects_development_sidecar_security() {
        // Arrange
        let credentials = credentials();

        // Act
        let plan = DeploymentPlan::new(
            DeploymentProfile::RemoteProductionEngine,
            HostOs::Linux,
            SidecarEnforcement::UnverifiedDevelopment,
            credentials,
        );

        // Assert
        assert_eq!(
            plan.expect_err("development security"),
            DeploymentError::DevelopmentClaimedAsProduction
        );
    }

    #[test]
    fn credentials_cannot_be_copied_across_boundaries() {
        // Arrange
        let reused = HostCredentials::new(
            "shared",
            "bridge-token",
            "plugin-token",
            "provider-token",
            "shared",
        );
        let missing = HostCredentials::new(
            "engine-token",
            " ",
            "plugin-token",
            "provider-token",
            "secret-token",
        );

        // Act / Assert
        assert_eq!(
            reused.expect_err("reuse"),
            DeploymentError::CredentialReuse("secrets")
        );
        assert_eq!(
            missing.expect_err("missing"),
            DeploymentError::CredentialMissing("bridge")
        );
    }

    #[test]
    fn linux_production_plan_and_catalog_cover_required_profiles() {
        // Arrange
        let credentials = credentials();

        // Act
        let plan = DeploymentPlan::new(
            DeploymentProfile::NativeSidecarProduction,
            HostOs::Linux,
            SidecarEnforcement::LinuxCgroupV2Landlock,
            credentials,
        )
        .expect("linux production");
        let ids = catalog_profile_ids();

        // Assert
        assert!(!plan.development_only());
        assert_eq!(plan.os(), HostOs::Linux);
        assert_eq!(
            plan.enforcement(),
            SidecarEnforcement::LinuxCgroupV2Landlock
        );
        assert!(catalog_json().contains("\"docker\": \"optional\""));
        assert_eq!(
            ids,
            vec![
                "stateless",
                "durable-production",
                "conformance",
                "remote-production-engine",
                "local-single-node-development",
                "native-sidecar-production",
                "native-sidecar-trusted",
                "docker-oci-packaging",
                "external-provider-host",
            ]
        );
    }

    #[test]
    fn first_release_integration_catalog_excludes_unannounced_adapters() {
        // Arrange
        let catalog: serde_json::Value =
            serde_json::from_str(catalog_json()).expect("deployment profile catalog");

        // Act
        let supported = &catalog["firstReleaseIntegrations"]["supported"];
        let not_announced = &catalog["firstReleaseIntegrations"]["notAnnounced"];

        // Assert
        assert_eq!(
            supported,
            &serde_json::json!([
                "postgresql",
                "oidc",
                "telemetry-otlp",
                "telemetry-stdout",
                "secret-env",
                "secret-file",
                "audit",
                "vault"
            ])
        );
        assert_eq!(
            not_announced,
            &serde_json::json!(["redis", "kafka", "objects-s3"])
        );
    }

    #[test]
    fn trusted_native_sidecar_profile_covers_all_supported_os_without_claiming_isolation() {
        // Arrange
        let supported_os = [HostOs::Linux, HostOs::Macos, HostOs::Windows];

        // Act
        let plans = supported_os.map(|os| {
            DeploymentPlan::new(
                DeploymentProfile::NativeSidecarTrusted,
                os,
                SidecarEnforcement::TrustedNative,
                credentials(),
            )
            .expect("trusted native profile")
        });
        let isolated_mismatch = DeploymentPlan::new(
            DeploymentProfile::NativeSidecarTrusted,
            HostOs::Macos,
            SidecarEnforcement::LinuxCgroupV2Landlock,
            credentials(),
        );

        // Assert
        assert!(plans.iter().all(|plan| !plan.development_only()));
        assert!(
            plans
                .iter()
                .all(|plan| plan.enforcement() == SidecarEnforcement::TrustedNative)
        );
        assert_eq!(
            isolated_mismatch.expect_err("profile posture mismatch"),
            DeploymentError::TrustedNativeProfileMismatch
        );
    }

    #[test]
    fn deployment_catalog_links_durable_host_profile_without_changing_deployment_authority() {
        // Arrange
        let catalog: serde_json::Value =
            serde_json::from_str(catalog_json()).expect("deployment profile catalog");

        // Act
        let host_profiles = catalog["hostProfiles"]
            .as_array()
            .expect("host profile catalog");
        let stateless = host_profiles
            .iter()
            .find(|profile| profile["id"] == "stateless")
            .expect("stateless profile");
        let durable = host_profiles
            .iter()
            .find(|profile| profile["id"] == "durable-production")
            .expect("durable production profile");
        let deployments = catalog["profiles"].as_array().expect("deployments");
        let remote = deployments
            .iter()
            .find(|profile| profile["id"] == "remote-production-engine")
            .expect("remote production deployment");

        // Assert
        assert_eq!(stateless["availability"], "available");
        assert_eq!(stateless["requiredProviders"].as_array().unwrap().len(), 0);
        assert_eq!(durable["version"], 1);
        assert_eq!(durable["availability"], "available");
        assert_eq!(remote["durableAuthority"], "host-injected");
        assert_eq!(remote["hostProfiles"][0], "durable-production");
    }

    #[test]
    fn local_development_allows_macos_without_claiming_isolation() {
        // Arrange
        let credentials = credentials();

        // Act
        let plan = DeploymentPlan::new(
            DeploymentProfile::LocalSingleNodeDevelopment,
            HostOs::Macos,
            SidecarEnforcement::UnverifiedDevelopment,
            credentials,
        )
        .expect("development");

        // Assert
        assert!(plan.development_only());
        assert_eq!(
            plan.profile(),
            DeploymentProfile::LocalSingleNodeDevelopment
        );
    }

    #[test]
    fn production_profiles_require_linux_enforcement_and_keep_credentials_distinct() {
        // Arrange
        let credentials = credentials();

        // Act
        let plan = DeploymentPlan::new(
            DeploymentProfile::RemoteProductionEngine,
            HostOs::Linux,
            SidecarEnforcement::LinuxCgroupV2Landlock,
            credentials,
        )
        .expect("linux remote");
        let credentials = plan.credentials();
        let macos_landlock = DeploymentPlan::new(
            DeploymentProfile::LocalSingleNodeDevelopment,
            HostOs::Macos,
            SidecarEnforcement::LinuxCgroupV2Landlock,
            HostCredentials::new("e", "b", "p", "v", "s").expect("distinct"),
        );
        let docker = DeploymentPlan::new(
            DeploymentProfile::DockerOciPackaging,
            HostOs::Linux,
            SidecarEnforcement::HostPolicy,
            HostCredentials::new("e3", "b3", "p3", "v3", "s3").expect("distinct"),
        )
        .expect("docker");
        let provider = DeploymentPlan::new(
            DeploymentProfile::ExternalProviderHost,
            HostOs::Macos,
            SidecarEnforcement::BridgeConformance,
            HostCredentials::new("e4", "b4", "p4", "v4", "s4").expect("distinct"),
        )
        .expect("provider");

        // Assert
        assert_eq!(plan.profile(), DeploymentProfile::RemoteProductionEngine);
        assert_eq!(credentials.engine(), "engine-token");
        assert_eq!(credentials.bridge(), "bridge-token");
        assert_eq!(credentials.plugin(), "plugin-token");
        assert_eq!(credentials.provider(), "provider-token");
        assert_eq!(credentials.secrets(), "secret-token");
        assert_eq!(
            macos_landlock.expect_err("macos landlock"),
            DeploymentError::ProductionSidecarUnavailable
        );
        assert_eq!(docker.os(), HostOs::Linux);
        assert_eq!(provider.profile(), DeploymentProfile::ExternalProviderHost);
        assert_eq!(
            DeploymentError::CredentialReuse("engine").to_string(),
            "credential reused across engine boundary"
        );
        assert_eq!(
            DeploymentError::CredentialMissing("plugin").to_string(),
            "plugin credential is required"
        );
        assert_eq!(
            DeploymentError::ProductionSidecarUnavailable.to_string(),
            "native sidecar production requires Linux cgroups v2 and Landlock"
        );
        assert_eq!(
            DeploymentError::DevelopmentClaimedAsProduction.to_string(),
            "development plugin security cannot be used as a production profile"
        );
        let _: &dyn ErrorError = &DeploymentError::ProductionSidecarUnavailable;
    }
}
