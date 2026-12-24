use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::fs::canonicalize as FsCanonicalize;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use flektor_plugin_sdk::OperatorError;
use flektor_plugin_sdk::sha256_hex;
use serde::Deserialize;

use crate::provider_python::wasm::{ModuleCache, WasmError, WasmInstancePool, WasmLimits};

const ABI_VERSION: &str = "flektor.python.abi/v1";
const PROFILE_VERSION: &str = "1.0.0";
const MAX_FUNCTION_ID_BYTES: usize = 256;
const MAX_SCOPE_KEY_BYTES: usize = 256;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PythonProviderProfile {
    pub contract_version: String,
    pub abi_version: String,
    pub module_root: PathBuf,
    pub functions: Vec<FunctionRegistration>,
    #[serde(default = "default_max_cached_modules")]
    pub max_cached_modules: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FunctionRegistration {
    pub scope_key: String,
    pub function_id: String,
    pub module_path: PathBuf,
    pub module_digest: String,
    pub export: String,
    #[serde(default)]
    pub host_imports: BTreeSet<String>,
    #[serde(default = "default_true")]
    pub deterministic: bool,
    #[serde(default)]
    pub limits: FunctionLimits,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FunctionLimits {
    pub max_memory_bytes: Option<usize>,
    pub fuel_per_execution: Option<u64>,
    pub max_table_elements: Option<usize>,
    pub max_input_bytes: Option<usize>,
    pub max_output_bytes: Option<usize>,
    pub execution_timeout_ms: Option<u64>,
    pub max_module_bytes: Option<usize>,
    pub max_wasm_stack: Option<usize>,
}

#[derive(Clone)]
pub struct RegisteredFunction {
    pub scope_key: String,
    pub function_id: String,
    pub module_digest: String,
    pub export: String,
    pub deterministic: bool,
    pub limits: WasmLimits,
    pub module_bytes: Arc<[u8]>,
    pub pool: Arc<WasmInstancePool>,
}

#[derive(Default)]
pub struct PythonFunctionRegistry {
    functions: BTreeMap<(String, String), RegisteredFunction>,
}

impl PythonProviderProfile {
    pub fn build(self) -> Result<PythonFunctionRegistry, OperatorError> {
        if self.contract_version != PROFILE_VERSION
            || self.abi_version != ABI_VERSION
            || self.functions.is_empty()
            || self.max_cached_modules == 0
            || self.max_cached_modules > WasmLimits::default().max_cached_modules
        {
            return Err(Self::invalid_profile());
        }
        let root = FsCanonicalize(&self.module_root).map_err(|_| Self::invalid_profile())?;
        if !root.is_dir() {
            return Err(Self::invalid_profile());
        }

        let ceiling = WasmLimits::default();
        let mut registry = PythonFunctionRegistry::default();
        let mut modules =
            BTreeMap::<(String, usize), (Arc<[u8]>, Arc<ModuleCache>, Arc<WasmInstancePool>)>::new(
            );
        for registration in self.functions {
            let limits = registration.limits.within(&ceiling)?;
            if !Self::valid_identifier(&registration.scope_key, MAX_SCOPE_KEY_BYTES)
                || !Self::valid_identifier(&registration.function_id, MAX_FUNCTION_ID_BYTES)
                || registration.export.trim().is_empty()
                || !registration.host_imports.is_empty()
                || !Self::valid_digest(&registration.module_digest)
                || !registration.deterministic
            {
                return Err(Self::invalid_profile());
            }
            let module_bytes = Self::read_module(&root, &registration.module_path, &limits)?;
            let actual_digest = format!("sha256:{}", sha256_hex(&module_bytes));
            if actual_digest != registration.module_digest {
                return Err(OperatorError::new(
                    "PYTHON_MODULE_DIGEST_MISMATCH",
                    "registered Python module digest does not match the module bytes",
                ));
            }
            let module_key = (registration.module_digest.clone(), limits.max_wasm_stack);
            let (cached_bytes, cache, pool) = if let Some(cached) = modules.get(&module_key) {
                cached.clone()
            } else {
                if modules.len() >= self.max_cached_modules {
                    return Err(OperatorError::new(
                        "EXTERNAL_LIMIT_EXCEEDED",
                        "registered Python modules exceed the module cache limit",
                    ));
                }
                let mut module_limits = ceiling.clone();
                module_limits.max_cached_modules = 1;
                module_limits.max_wasm_stack = limits.max_wasm_stack;
                let cache = ModuleCache::new(&module_limits)
                    .map_err(|error| Self::wasm_configuration_error(&error))?;
                let pool = WasmInstancePool::new(Arc::clone(&cache), module_limits);
                let cached_bytes: Arc<[u8]> = Arc::from(module_bytes);
                modules.insert(
                    module_key,
                    (
                        Arc::clone(&cached_bytes),
                        Arc::clone(&cache),
                        Arc::clone(&pool),
                    ),
                );
                (cached_bytes, cache, pool)
            };
            cache
                .validate_abi(&cached_bytes, &registration.export, limits.max_memory_bytes)
                .map_err(|error| Self::wasm_configuration_error(&error))?;
            if registry.functions.keys().any(|(scope, id)| {
                scope == &registration.scope_key && id == &registration.function_id
            }) {
                return Err(OperatorError::new(
                    "PYTHON_FUNCTION_REGISTRATION_CONFLICT",
                    "Python function registration is duplicated or conflicts with another digest",
                ));
            }
            registry.register(RegisteredFunction {
                scope_key: registration.scope_key,
                function_id: registration.function_id,
                module_digest: registration.module_digest,
                export: registration.export,
                deterministic: registration.deterministic,
                limits,
                module_bytes: cached_bytes,
                pool,
            })?;
        }
        Ok(registry)
    }

    fn valid_identifier(value: &str, max_bytes: usize) -> bool {
        !value.trim().is_empty() && value.len() <= max_bytes && !value.chars().any(char::is_control)
    }

    fn valid_digest(value: &str) -> bool {
        value.strip_prefix("sha256:").is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
    }

    fn read_module(
        root: &Path,
        relative_path: &Path,
        limits: &WasmLimits,
    ) -> Result<Vec<u8>, OperatorError> {
        if relative_path.is_absolute()
            || relative_path
                .components()
                .any(|component| !matches!(component, Component::Normal(_)))
        {
            return Err(Self::invalid_profile());
        }
        let path = FsCanonicalize(root.join(relative_path)).map_err(|_| Self::invalid_profile())?;
        if !path.starts_with(root) {
            return Err(Self::invalid_profile());
        }
        let file = File::open(path).map_err(|_| Self::invalid_profile())?;
        let size = file.metadata().map_err(|_| Self::invalid_profile())?.len();
        if size == 0 || size > limits.max_module_bytes as u64 {
            return Err(OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "registered Python module exceeds its configured size limit",
            ));
        }
        let mut bytes = Vec::with_capacity(size as usize);
        file.take(limits.max_module_bytes.saturating_add(1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| Self::invalid_profile())?;
        if bytes.len() > limits.max_module_bytes {
            return Err(OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "registered Python module exceeds its configured size limit",
            ));
        }
        Ok(bytes)
    }

    fn invalid_profile() -> OperatorError {
        OperatorError::new(
            "PYTHON_FUNCTION_REGISTRY_INVALID",
            "Python function profile is invalid or references an unavailable module",
        )
    }

    fn wasm_configuration_error(error: &WasmError) -> OperatorError {
        OperatorError::new("PYTHON_WASM_ABI_INVALID", error.to_string())
    }
}

impl FunctionLimits {
    fn within(self, ceiling: &WasmLimits) -> Result<WasmLimits, OperatorError> {
        let limits = WasmLimits {
            max_memory_bytes: self.max_memory_bytes.unwrap_or(ceiling.max_memory_bytes),
            fuel_per_execution: self
                .fuel_per_execution
                .unwrap_or(ceiling.fuel_per_execution),
            max_table_elements: self
                .max_table_elements
                .unwrap_or(ceiling.max_table_elements),
            max_input_bytes: self.max_input_bytes.unwrap_or(ceiling.max_input_bytes),
            max_output_bytes: self.max_output_bytes.unwrap_or(ceiling.max_output_bytes),
            execution_timeout: self
                .execution_timeout_ms
                .map(Duration::from_millis)
                .unwrap_or(ceiling.execution_timeout),
            max_module_bytes: self.max_module_bytes.unwrap_or(ceiling.max_module_bytes),
            max_cached_modules: ceiling.max_cached_modules,
            max_wasm_stack: self.max_wasm_stack.unwrap_or(ceiling.max_wasm_stack),
        };
        if limits.validate().is_err()
            || limits.max_memory_bytes > ceiling.max_memory_bytes
            || limits.fuel_per_execution > ceiling.fuel_per_execution
            || limits.max_table_elements > ceiling.max_table_elements
            || limits.max_input_bytes > ceiling.max_input_bytes
            || limits.max_output_bytes > ceiling.max_output_bytes
            || limits.execution_timeout > ceiling.execution_timeout
            || limits.max_module_bytes > ceiling.max_module_bytes
            || limits.max_wasm_stack > ceiling.max_wasm_stack
        {
            return Err(OperatorError::new(
                "PYTHON_FUNCTION_REGISTRY_INVALID",
                "Python function limits exceed the Host safety ceiling",
            ));
        }
        Ok(limits)
    }
}

impl PythonFunctionRegistry {
    pub fn register(&mut self, function: RegisteredFunction) -> Result<(), OperatorError> {
        let key = (function.scope_key.clone(), function.function_id.clone());
        if let Some(previous) = self.functions.get(&key) {
            let code = if previous.module_digest != function.module_digest {
                "PYTHON_FUNCTION_REGISTRATION_CONFLICT"
            } else {
                "PYTHON_FUNCTION_REGISTRATION_DUPLICATE"
            };
            return Err(OperatorError::new(
                code,
                "Python function registration is immutable",
            ));
        }
        self.functions.insert(key, function);
        Ok(())
    }

    pub fn resolve(
        &self,
        scope_key: &str,
        function_id: &str,
    ) -> Result<&RegisteredFunction, OperatorError> {
        self.functions
            .get(&(scope_key.to_owned(), function_id.to_owned()))
            .ok_or_else(|| {
                OperatorError::new(
                    "PYTHON_FUNCTION_NOT_FOUND",
                    "Python function is not registered for this workflow scope",
                )
            })
    }
}

fn default_max_cached_modules() -> usize {
    WasmLimits::default().max_cached_modules
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::{PythonFunctionRegistry, PythonProviderProfile, RegisteredFunction};
    use crate::provider_python::PythonProvider;
    use crate::provider_python::wasm::{
        IDENTITY_ABI_MODULE, ModuleCache, WasmInstancePool, WasmLimits,
    };
    use flektor_plugin_sdk::ConnectorPackage;
    use flektor_plugin_sdk::sha256_hex;
    use serde_json::{Value, json};
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::path::PathBuf;
    use std::process::id as ProcessId;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT_DIRECTORY: AtomicUsize = AtomicUsize::new(0);

    struct ModuleDirectory(PathBuf);

    impl ModuleDirectory {
        fn new() -> Self {
            let number = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path =
                EnvTempDir().join(format!("flektor-python-registry-{}-{number}", ProcessId()));
            fs::create_dir_all(&path).expect("module directory");
            Self(path)
        }

        fn write(&self, name: &str, bytes: &[u8]) {
            fs::write(self.0.join(name), bytes).expect("module fixture");
        }

        fn profile(&self, module_digest: &str) -> Value {
            json!({
                "contractVersion": "1.0.0",
                "abiVersion": "flektor.python.abi/v1",
                "moduleRoot": self.0,
                "functions": [{
                    "scopeKey": "org/project/prod",
                    "functionId": "identity",
                    "modulePath": "identity.wasm",
                    "moduleDigest": module_digest,
                    "export": "run"
                }]
            })
        }
    }

    impl Drop for ModuleDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn host_registry_preflights_scope_digest_and_versioned_abi() {
        // Arrange
        let directory = ModuleDirectory::new();
        directory.write("identity.wasm", IDENTITY_ABI_MODULE);
        let digest = format!("sha256:{}", sha256_hex(IDENTITY_ABI_MODULE));
        let profile = serde_json::from_value::<PythonProviderProfile>(directory.profile(&digest))
            .expect("profile shape");

        // Act
        let registry = profile.build().expect("preflighted registry");
        let found = registry.resolve("org/project/prod", "identity");
        let other_scope = registry.resolve("org/other/prod", "identity");
        let other_function = registry.resolve("org/project/prod", "missing");

        // Assert
        assert_eq!(found.expect("registered function").export, "run");
        assert_eq!(
            other_scope.err().expect("scope isolation").code,
            "PYTHON_FUNCTION_NOT_FOUND"
        );
        assert_eq!(
            other_function.err().expect("unknown function").code,
            "PYTHON_FUNCTION_NOT_FOUND"
        );
    }

    #[test]
    fn configured_package_selects_wasm_without_capability_forwarding() {
        // Arrange
        let directory = ModuleDirectory::new();
        directory.write("identity.wasm", IDENTITY_ABI_MODULE);
        let digest = format!("sha256:{}", sha256_hex(IDENTITY_ABI_MODULE));

        // Act
        let package = PythonProvider::configured_package(directory.profile(&digest))
            .expect("configured provider package");
        let descriptor = &package.operators()[0].descriptor;

        // Assert
        assert!(descriptor.capabilities.is_empty());
        assert!(descriptor.capability_requirements.is_empty());
        assert!(
            descriptor
                .required_ports
                .iter()
                .any(|port| port == "external_execution_reservation")
        );
    }

    #[test]
    fn host_registry_rejects_a_digest_mismatch_before_registration() {
        // Arrange
        let directory = ModuleDirectory::new();
        directory.write("identity.wasm", IDENTITY_ABI_MODULE);
        let profile = serde_json::from_value::<PythonProviderProfile>(
            directory.profile(&format!("sha256:{}", "0".repeat(64))),
        )
        .expect("profile shape");

        // Act
        let result = profile.build();

        // Assert
        assert_eq!(
            result.err().expect("digest mismatch").code,
            "PYTHON_MODULE_DIGEST_MISMATCH"
        );
    }

    #[test]
    fn missing_module_fails_during_host_preflight() {
        // Arrange
        let directory = ModuleDirectory::new();
        let mut profile = directory.profile(&format!("sha256:{}", "0".repeat(64)));
        profile["functions"][0]["modulePath"] = json!("missing.wasm");
        let profile =
            serde_json::from_value::<PythonProviderProfile>(profile).expect("profile shape");

        // Act
        let result = profile.build();

        // Assert
        assert_eq!(
            result
                .err()
                .expect("missing module is rejected before admission")
                .code,
            "PYTHON_FUNCTION_REGISTRY_INVALID"
        );
    }

    #[test]
    fn function_ids_cannot_be_replaced_with_another_digest() {
        // Arrange
        let limits = WasmLimits::default();
        let cache = ModuleCache::new(&limits).expect("engine");
        let pool = WasmInstancePool::new(Arc::clone(&cache), limits.clone());
        let function = |module_digest: &str| RegisteredFunction {
            scope_key: "org/project/prod".into(),
            function_id: "identity".into(),
            module_digest: module_digest.into(),
            export: "run".into(),
            deterministic: true,
            limits: limits.clone(),
            module_bytes: Arc::from(IDENTITY_ABI_MODULE),
            pool: Arc::clone(&pool),
        };
        let mut registry = PythonFunctionRegistry::default();

        // Act
        registry
            .register(function(&format!("sha256:{}", "a".repeat(64))))
            .expect("first registration");
        let conflict = registry.register(function(&format!("sha256:{}", "b".repeat(64))));
        let duplicate = registry.register(function(&format!("sha256:{}", "a".repeat(64))));

        // Assert
        assert_eq!(
            conflict.expect_err("different digest rejected").code,
            "PYTHON_FUNCTION_REGISTRATION_CONFLICT"
        );
        assert_eq!(
            duplicate.expect_err("duplicate rejected").code,
            "PYTHON_FUNCTION_REGISTRATION_DUPLICATE"
        );
    }

    #[test]
    fn host_registry_rejects_paths_imports_and_limits_outside_the_profile_contract() {
        // Arrange
        let directory = ModuleDirectory::new();
        directory.write("identity.wasm", IDENTITY_ABI_MODULE);
        let digest = format!("sha256:{}", sha256_hex(IDENTITY_ABI_MODULE));
        let base = directory.profile(&digest);
        let mut traversal = base.clone();
        traversal["functions"][0]["modulePath"] = json!("../identity.wasm");
        let mut import = base.clone();
        import["functions"][0]["hostImports"] = json!(["clock"]);
        let mut too_much_fuel = base;
        too_much_fuel["functions"][0]["limits"]["fuelPerExecution"] = json!(u64::MAX);

        // Act

        // Assert
        assert!(
            [traversal, import, too_much_fuel]
                .into_iter()
                .map(|value| {
                    serde_json::from_value::<PythonProviderProfile>(value)
                        .expect("profile shape")
                        .build()
                })
                .all(|result| {
                    result.is_err_and(|error| error.code == "PYTHON_FUNCTION_REGISTRY_INVALID")
                })
        );
    }

    #[test]
    fn cache_ceiling_counts_compiled_module_engines_for_each_stack_profile() {
        // Arrange
        let directory = ModuleDirectory::new();
        directory.write("identity.wasm", IDENTITY_ABI_MODULE);
        let digest = format!("sha256:{}", sha256_hex(IDENTITY_ABI_MODULE));
        let mut profile = directory.profile(&digest);
        profile["maxCachedModules"] = json!(1);
        let mut second = profile["functions"][0].clone();
        second["functionId"] = json!("identity-with-smaller-stack");
        second["limits"]["maxWasmStack"] = json!(256 * 1024);
        profile["functions"].as_array_mut().unwrap().push(second);

        // Act
        let result = serde_json::from_value::<PythonProviderProfile>(profile)
            .expect("profile shape")
            .build();

        // Assert
        assert_eq!(
            result.err().expect("cache ceiling").code,
            "EXTERNAL_LIMIT_EXCEEDED"
        );
    }
}
