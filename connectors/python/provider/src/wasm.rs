use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::Instant as TimeInstant;
use tokio::task::spawn_blocking as TaskSpawnBlocking;

use flektor_plugin_sdk::CancellationContext;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::time::{Instant, sleep_until};
use wasmtime::{
    Config, Engine, ExternType, Linker, Module, Store, StoreLimits, StoreLimitsBuilder, ValType,
};

#[cfg(test)]
pub(crate) const IDENTITY_ABI_MODULE: &[u8] =
    include_bytes!("../tests/fixtures/python_abi_identity.wasm");

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct WasmLimits {
    pub max_memory_bytes: usize,
    pub fuel_per_execution: u64,
    pub max_table_elements: usize,

    pub max_input_bytes: usize,

    pub max_output_bytes: usize,

    pub execution_timeout: Duration,

    pub max_module_bytes: usize,

    pub max_cached_modules: usize,

    pub max_wasm_stack: usize,
}

impl Default for WasmLimits {
    fn default() -> Self {
        Self {
            max_memory_bytes: 128 * 1024 * 1024,
            fuel_per_execution: 1_000_000,
            max_table_elements: 10_000,
            max_input_bytes: 2 * 1024 * 1024,
            max_output_bytes: 2 * 1024 * 1024,
            execution_timeout: Duration::from_secs(30),
            max_module_bytes: 32 * 1024 * 1024,
            max_cached_modules: 64,
            max_wasm_stack: 512 * 1024,
        }
    }
}

impl WasmLimits {
    pub fn validate(&self) -> Result<(), WasmError> {
        if self.max_memory_bytes == 0
            || self.fuel_per_execution == 0
            || self.max_table_elements == 0
            || self.max_input_bytes == 0
            || self.max_output_bytes == 0
            || self.max_module_bytes == 0
            || self.max_cached_modules == 0
            || self.max_wasm_stack == 0
            || self.execution_timeout.is_zero()
        {
            return Err(WasmError::SecurityViolation(
                "all WASM limits must be greater than zero".into(),
            ));
        }
        Ok(())
    }

    pub fn fuel_for_timeout(&self, timeout: Duration) -> u64 {
        self.fuel_per_execution
            .saturating_mul(timeout.as_millis().max(1) as u64)
            .saturating_div(1_000)
            .max(1)
    }
}

#[derive(Debug, Error)]
pub enum WasmError {
    #[error("WASM module compilation failed: <redacted>")]
    Compile(String),
    #[error("WASM execution timed out after fuel exhaustion")]
    Timeout,
    #[error("WASM execution was cancelled")]
    Cancelled,
    #[error("WASM security limit exceeded: <redacted>")]
    SecurityViolation(String),
    #[error("WASM trap: <redacted>")]
    WasmTrap(String),
    #[error("WASM export is missing: <redacted>")]
    MissingExport(String),
}

pub struct ModuleCache {
    engine: Engine,
    modules: Mutex<HashMap<[u8; 32], Module>>,
    compilations: AtomicUsize,
    limits: WasmLimits,
}

impl ModuleCache {
    pub fn new(limits: &WasmLimits) -> Result<Arc<Self>, WasmError> {
        limits.validate()?;
        let mut config = Config::new();
        config.consume_fuel(true);
        config.epoch_interruption(true);
        config.max_wasm_stack(limits.max_wasm_stack);
        config.wasm_multi_memory(false);
        let engine = Engine::new(&config).map_err(|error| WasmError::Compile(error.to_string()))?;
        Ok(Arc::new(Self {
            engine,
            modules: Mutex::new(HashMap::new()),
            compilations: AtomicUsize::new(0),
            limits: limits.clone(),
        }))
    }

    pub fn compile(&self, bytes: &[u8]) -> Result<Module, WasmError> {
        if bytes.len() > self.limits.max_module_bytes {
            return Err(WasmError::SecurityViolation(format!(
                "module is {} bytes, over the {} byte limit",
                bytes.len(),
                self.limits.max_module_bytes
            )));
        }
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if let Some(module) = self
            .modules
            .lock()
            .map_err(|_| WasmError::Compile("module cache lock poisoned".into()))?
            .get(&digest)
            .cloned()
        {
            return Ok(module);
        }
        let module = Module::new(&self.engine, bytes)
            .map_err(|error| WasmError::Compile(error.to_string()))?;
        let mut modules = self
            .modules
            .lock()
            .map_err(|_| WasmError::Compile("module cache lock poisoned".into()))?;
        if modules.len() >= self.limits.max_cached_modules
            && let Some(evict) = modules.keys().next().copied()
        {
            modules.remove(&evict);
        }
        let module = modules.entry(digest).or_insert_with(|| {
            self.compilations.fetch_add(1, Ordering::Relaxed);
            module
        });
        Ok(module.clone())
    }

    pub fn cached_modules(&self) -> usize {
        self.modules.lock().map_or(0, |modules| modules.len())
    }

    pub fn compilation_count(&self) -> usize {
        self.compilations.load(Ordering::Relaxed)
    }

    pub fn validate_abi(
        &self,
        bytes: &[u8],
        export: &str,
        max_memory_bytes: usize,
    ) -> Result<Module, WasmError> {
        let module = self.compile(bytes)?;
        if module.imports().next().is_some() {
            return Err(WasmError::SecurityViolation(
                "module imports are not declared by the ABI profile".into(),
            ));
        }
        let mut memory_valid = false;
        let mut alloc_valid = false;
        let mut dealloc_valid = false;
        let mut function_valid = false;
        for item in module.exports() {
            match item.name() {
                "memory" => {
                    memory_valid = item.ty().memory().is_some_and(|memory| {
                        memory.minimum().saturating_mul(64 * 1024) <= max_memory_bytes as u64
                    });
                }
                "alloc" => {
                    alloc_valid = Self::has_signature(&item.ty(), &[ValType::I32], &[ValType::I32])
                }
                "dealloc" => {
                    dealloc_valid =
                        Self::has_signature(&item.ty(), &[ValType::I32, ValType::I32], &[])
                }
                name if name == export => {
                    function_valid = Self::has_signature(
                        &item.ty(),
                        &[ValType::I32, ValType::I32],
                        &[ValType::I32, ValType::I32],
                    )
                }
                _ => {}
            }
        }
        if !memory_valid {
            return Err(WasmError::MissingExport("memory".into()));
        }
        if !alloc_valid {
            return Err(WasmError::MissingExport("alloc".into()));
        }
        if !dealloc_valid {
            return Err(WasmError::MissingExport("dealloc".into()));
        }
        if !function_valid {
            return Err(WasmError::MissingExport(export.into()));
        }
        Ok(module)
    }

    fn has_signature(ty: &ExternType, params: &[ValType], results: &[ValType]) -> bool {
        ty.func().is_some_and(|function| {
            let actual_params = function.params().collect::<Vec<_>>();
            let actual_results = function.results().collect::<Vec<_>>();
            actual_params.len() == params.len()
                && actual_results.len() == results.len()
                && actual_params.iter().zip(params).all(|(actual, expected)| {
                    matches!((actual, expected), (ValType::I32, ValType::I32))
                })
                && actual_results
                    .iter()
                    .zip(results)
                    .all(|(actual, expected)| {
                        matches!((actual, expected), (ValType::I32, ValType::I32))
                    })
        })
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }
}

struct StoreState {
    limits: StoreLimits,
}

struct EpochInterrupter {
    cancellation: Arc<CancellationContext>,
    engine: Engine,
    interrupted: bool,
}

impl EpochInterrupter {
    fn new(cancellation: Arc<CancellationContext>, engine: Engine) -> Self {
        Self {
            cancellation,
            engine,
            interrupted: false,
        }
    }

    fn interrupt(&mut self) {
        if !self.interrupted {
            self.interrupted = true;
            self.cancellation.cancel();
            self.engine.increment_epoch();
        }
    }

    fn finish(&mut self) {
        self.interrupted = true;
    }
}

impl Drop for EpochInterrupter {
    fn drop(&mut self) {
        self.interrupt();
    }
}

pub struct WasmInstancePool {
    modules: Arc<ModuleCache>,
    limits: WasmLimits,
    available: Mutex<Vec<usize>>,
    next_generation: AtomicUsize,
    execution: Arc<Semaphore>,
}

impl WasmInstancePool {
    pub fn new(modules: Arc<ModuleCache>, limits: WasmLimits) -> Arc<Self> {
        Arc::new(Self {
            modules,
            limits,
            available: Mutex::new(Vec::new()),
            next_generation: AtomicUsize::new(0),
            execution: Arc::new(Semaphore::new(1)),
        })
    }

    pub fn execute_zero_arg(&self, bytes: &[u8], export: &str) -> Result<i32, WasmError> {
        let module = self.modules.compile(bytes)?;
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .available
            .lock()
            .map_err(|_| WasmError::SecurityViolation("pool lock poisoned".into()))?
            .pop();

        let store_limits = StoreLimitsBuilder::new()
            .memory_size(self.limits.max_memory_bytes)
            .table_elements(self.limits.max_table_elements)
            .build();
        let mut store = Store::new(
            self.modules.engine(),
            StoreState {
                limits: store_limits,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(self.limits.fuel_for_timeout(self.limits.execution_timeout))
            .map_err(|error| WasmError::Compile(error.to_string()))?;
        store.set_epoch_deadline(1);

        let linker = Linker::new(self.modules.engine());
        let instance = linker.instantiate(&mut store, &module).map_err(|error| {
            let fuel = store.get_fuel().ok();
            map_trap(&error, fuel)
        })?;
        let function = instance
            .get_typed_func::<(), i32>(&mut store, export)
            .map_err(|_| WasmError::MissingExport(export.into()))?;
        let result = function.call(&mut store, ()).map_err(|error| {
            let fuel = store.get_fuel().ok();
            map_trap(&error, fuel)
        });
        self.available
            .lock()
            .map_err(|_| WasmError::SecurityViolation("pool lock poisoned".into()))?
            .push(generation);
        result
    }

    pub fn generation_count(&self) -> usize {
        self.next_generation.load(Ordering::Relaxed)
    }

    pub async fn execute_json(
        self: &Arc<Self>,
        bytes: Arc<[u8]>,
        input: Value,
        export: String,
        limits: WasmLimits,
        cancellation: Arc<CancellationContext>,
        deadline: Option<TimeInstant>,
    ) -> Result<Value, WasmError> {
        if cancellation.is_cancelled() {
            return Err(WasmError::Cancelled);
        }
        let started = Instant::now();
        let timeout_at = started + limits.execution_timeout;
        let deadline_at = deadline
            .map(Instant::from_std)
            .map_or(timeout_at, |deadline| deadline.min(timeout_at));
        let permit = tokio::select! {
            permit = Arc::clone(&self.execution).acquire_owned() => {
                permit.map_err(|_| WasmError::SecurityViolation("execution pool is unavailable".into()))?
            }
            _ = cancellation.cancelled() => return Err(WasmError::Cancelled),
            _ = sleep_until(deadline_at) => return Err(WasmError::Timeout),
        };
        let modules = Arc::clone(&self.modules);
        let local_cancellation = Arc::new(CancellationContext::default());
        let task_cancellation = Arc::clone(&local_cancellation);
        let task_input = input;
        let task_export = export;
        let task_limits = limits;
        let mut interrupter = EpochInterrupter::new(
            Arc::clone(&local_cancellation),
            self.modules.engine().clone(),
        );
        let mut task = TaskSpawnBlocking(move || {
            let _permit = permit;
            Self::execute_json_blocking(
                &modules,
                &bytes,
                &task_input,
                &task_export,
                &task_limits,
                &task_cancellation,
            )
        });
        tokio::select! {
            result = &mut task => {
                interrupter.finish();
                result.map_err(|_| WasmError::WasmTrap("WASM worker failed".into()))?
            }
            _ = cancellation.cancelled() => {
                interrupter.interrupt();
                let _ = task.await;
                Err(WasmError::Cancelled)
            }
            _ = sleep_until(deadline_at) => {
                interrupter.interrupt();
                let _ = task.await;
                Err(WasmError::Timeout)
            }
        }
    }

    fn execute_json_blocking(
        modules: &ModuleCache,
        bytes: &[u8],
        input: &Value,
        export: &str,
        limits: &WasmLimits,
        cancellation: &CancellationContext,
    ) -> Result<Value, WasmError> {
        if cancellation.is_cancelled() {
            return Err(WasmError::Cancelled);
        }
        let module = modules.compile(bytes)?;
        if cancellation.is_cancelled() {
            return Err(WasmError::Cancelled);
        }
        let store_limits = StoreLimitsBuilder::new()
            .memory_size(limits.max_memory_bytes)
            .table_elements(limits.max_table_elements)
            .instances(1)
            .memories(1)
            .tables(1)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(
            modules.engine(),
            StoreState {
                limits: store_limits,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(limits.fuel_per_execution)
            .map_err(|error| WasmError::Compile(error.to_string()))?;
        store.set_epoch_deadline(1);
        if cancellation.is_cancelled() {
            return Err(WasmError::Cancelled);
        }

        let linker = Linker::new(modules.engine());
        let instance = linker
            .instantiate(&mut store, &module)
            .map_err(|error| map_trap(&error, store.get_fuel().ok()))?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| WasmError::MissingExport("memory".into()))?;
        let alloc = instance
            .get_typed_func::<i32, i32>(&mut store, "alloc")
            .map_err(|_| WasmError::MissingExport("alloc".into()))?;
        let dealloc = instance
            .get_typed_func::<(i32, i32), ()>(&mut store, "dealloc")
            .map_err(|_| WasmError::MissingExport("dealloc".into()))?;
        let function = instance
            .get_typed_func::<(i32, i32), (i32, i32)>(&mut store, export)
            .map_err(|_| WasmError::MissingExport(export.into()))?;
        if cancellation.is_cancelled() {
            return Err(WasmError::Cancelled);
        }
        let input = serde_json::to_vec(input).map_err(|_error| {
            WasmError::SecurityViolation(format!(
                "encode guest input: {error}",
                error = "<redacted>"
            ))
        })?;
        if input.len() > limits.max_input_bytes {
            return Err(WasmError::SecurityViolation(format!(
                "guest input is over the {} byte limit",
                limits.max_input_bytes
            )));
        }
        let len = i32::try_from(input.len())
            .map_err(|_| WasmError::SecurityViolation("guest input is too large".into()))?;
        let ptr = alloc
            .call(&mut store, len)
            .map_err(|error| map_trap(&error, store.get_fuel().ok()))?;
        if ptr < 0 || memory.write(&mut store, ptr as usize, &input).is_err() {
            return Err(WasmError::SecurityViolation(
                "guest input buffer is out of bounds".into(),
            ));
        }
        let (result_ptr, result_len) = function
            .call(&mut store, (ptr, len))
            .map_err(|error| map_trap(&error, store.get_fuel().ok()))?;
        let result_ptr = usize::try_from(result_ptr)
            .map_err(|_| WasmError::SecurityViolation("guest output pointer is invalid".into()))?;
        let result_len = usize::try_from(result_len)
            .map_err(|_| WasmError::SecurityViolation("guest output length is invalid".into()))?;
        if result_len > limits.max_output_bytes {
            return Err(WasmError::SecurityViolation(format!(
                "guest output is {} bytes, over the {} byte limit",
                "<redacted>", limits.max_output_bytes
            )));
        }
        let end = result_ptr.checked_add(result_len).ok_or_else(|| {
            WasmError::SecurityViolation("guest output buffer overflows address space".into())
        })?;
        if end > memory.data_size(&store) {
            return Err(WasmError::SecurityViolation(
                "guest output buffer is out of bounds".into(),
            ));
        }
        let mut output = vec![0; result_len];
        memory
            .read(&store, result_ptr, &mut output)
            .map_err(|_error| {
                WasmError::SecurityViolation(format!(
                    "read guest output: {error}",
                    error = "<redacted>"
                ))
            })?;
        if usize::try_from(ptr).ok() != Some(result_ptr) {
            dealloc
                .call(&mut store, (ptr, len))
                .map_err(|error| map_trap(&error, store.get_fuel().ok()))?;
        }
        let output_len = i32::try_from(result_len)
            .map_err(|_| WasmError::SecurityViolation("guest output is too large".into()))?;
        dealloc
            .call(
                &mut store,
                (
                    i32::try_from(result_ptr).map_err(|_| {
                        WasmError::SecurityViolation("guest output pointer is invalid".into())
                    })?,
                    output_len,
                ),
            )
            .map_err(|error| map_trap(&error, store.get_fuel().ok()))?;
        serde_json::from_slice(&output).map_err(|_error| {
            WasmError::WasmTrap(format!(
                "guest returned invalid JSON: {error}",
                error = "<redacted>"
            ))
        })
    }
}

fn map_trap(error: &wasmtime::Error, remaining_fuel: Option<u64>) -> WasmError {
    if let Some(trap) = error.downcast_ref::<wasmtime::Trap>() {
        return match trap {
            wasmtime::Trap::OutOfFuel => WasmError::Timeout,
            wasmtime::Trap::MemoryOutOfBounds
            | wasmtime::Trap::TableOutOfBounds
            | wasmtime::Trap::AllocationTooLarge => {
                WasmError::SecurityViolation("WASM memory or table limit exceeded".into())
            }
            _ => WasmError::WasmTrap("<redacted>".into()),
        };
    }
    let diagnostic = format!("{error:#}").to_ascii_lowercase();
    if diagnostic.contains("memory growth failure")
        || diagnostic.contains("table growth failure")
        || diagnostic.contains("growing memory")
        || diagnostic.contains("growing table")
    {
        return WasmError::SecurityViolation("WASM memory or table limit exceeded".into());
    }
    if remaining_fuel == Some(0) {
        WasmError::Timeout
    } else {
        WasmError::WasmTrap("<redacted>".into())
    }
}

#[cfg(test)]
mod tests {
    use super::IDENTITY_ABI_MODULE;
    use crate::provider_python::wasm::{
        Duration, ModuleCache, WasmError, WasmInstancePool, WasmLimits, map_trap,
    };
    use flektor_plugin_sdk::CancellationContext;
    use serde_json::json;
    use std::sync::Arc;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::timeout as TimeTimeout;

    const MEMORY_GROW_ABI_MODULE: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x12, 0x03, 0x60, 0x01, 0x7f, 0x01,
        0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x00, 0x60, 0x02, 0x7f, 0x7f, 0x02, 0x7f, 0x7f, 0x03, 0x04,
        0x03, 0x00, 0x01, 0x02, 0x05, 0x03, 0x01, 0x00, 0x01, 0x07, 0x22, 0x04, 0x06, 0x6d, 0x65,
        0x6d, 0x6f, 0x72, 0x79, 0x02, 0x00, 0x05, 0x61, 0x6c, 0x6c, 0x6f, 0x63, 0x00, 0x00, 0x07,
        0x64, 0x65, 0x61, 0x6c, 0x6c, 0x6f, 0x63, 0x00, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x02,
        0x0a, 0x16, 0x03, 0x0a, 0x00, 0x41, 0x02, 0x40, 0x00, 0x1a, 0x41, 0x80, 0x08, 0x0b, 0x02,
        0x00, 0x0b, 0x06, 0x00, 0x20, 0x00, 0x20, 0x01, 0x0b,
    ];

    const NON_TERMINATING_ABI_MODULE: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x12, 0x03, 0x60, 0x01, 0x7f, 0x01,
        0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x00, 0x60, 0x02, 0x7f, 0x7f, 0x02, 0x7f, 0x7f, 0x03, 0x04,
        0x03, 0x00, 0x01, 0x02, 0x05, 0x03, 0x01, 0x00, 0x01, 0x07, 0x22, 0x04, 0x06, 0x6d, 0x65,
        0x6d, 0x6f, 0x72, 0x79, 0x02, 0x00, 0x05, 0x61, 0x6c, 0x6c, 0x6f, 0x63, 0x00, 0x00, 0x07,
        0x64, 0x65, 0x61, 0x6c, 0x6c, 0x6f, 0x63, 0x00, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x02,
        0x0a, 0x13, 0x03, 0x05, 0x00, 0x41, 0x80, 0x08, 0x0b, 0x02, 0x00, 0x0b, 0x08, 0x00, 0x03,
        0x40, 0x0c, 0x00, 0x0b, 0x00, 0x0b,
    ];

    #[test]
    fn abi_preflight_rejects_imports_and_requires_all_versioned_exports() {
        // Arrange
        let cache = ModuleCache::new(&WasmLimits::default()).expect("engine");
        let imported: &[u8] = &[
            0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
            0x02, 0x0e, 0x01, 0x04, 0x68, 0x6f, 0x73, 0x74, 0x05, 0x63, 0x6c, 0x6f, 0x63, 0x6b,
            0x00, 0x00,
        ];

        // Act
        let valid = cache.validate_abi(
            IDENTITY_ABI_MODULE,
            "run",
            WasmLimits::default().max_memory_bytes,
        );
        let undeclared_import =
            cache.validate_abi(imported, "run", WasmLimits::default().max_memory_bytes);
        let missing_export = cache.validate_abi(
            IDENTITY_ABI_MODULE,
            "missing",
            WasmLimits::default().max_memory_bytes,
        );

        // Assert
        assert!(valid.is_ok());
        assert!(matches!(
            undeclared_import,
            Err(WasmError::SecurityViolation(_))
        ));
        assert!(matches!(missing_export, Err(WasmError::MissingExport(_))));
    }

    #[tokio::test]
    async fn json_execution_uses_the_registered_export_and_enforces_output_size() {
        // Arrange
        let limits = WasmLimits::default();
        let cache = ModuleCache::new(&limits).expect("engine");
        cache
            .validate_abi(IDENTITY_ABI_MODULE, "run", limits.max_memory_bytes)
            .expect("valid ABI");
        let pool = WasmInstancePool::new(cache, limits.clone());
        let input = json!({"answer": 42});

        // Act
        let output = Arc::clone(&pool)
            .execute_json(
                Arc::from(IDENTITY_ABI_MODULE),
                input.clone(),
                "run".into(),
                limits.clone(),
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;
        let output_limit = Arc::clone(&pool)
            .execute_json(
                Arc::from(IDENTITY_ABI_MODULE),
                input,
                "run".into(),
                WasmLimits {
                    max_output_bytes: 1,
                    ..limits
                },
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;

        // Assert
        assert_eq!(output.expect("identity ABI output"), json!({"answer": 42}));
        assert!(matches!(output_limit, Err(WasmError::SecurityViolation(_))));
    }

    #[tokio::test]
    async fn json_execution_rejects_input_over_the_configured_byte_limit() {
        // Arrange
        let limits = WasmLimits {
            max_input_bytes: 1,
            ..WasmLimits::default()
        };
        let cache = ModuleCache::new(&limits).expect("engine");
        let pool = WasmInstancePool::new(cache, limits.clone());

        // Act
        let result = Arc::clone(&pool)
            .execute_json(
                Arc::from(IDENTITY_ABI_MODULE),
                json!({"answer": 42}),
                "run".into(),
                limits,
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;

        // Assert
        assert!(matches!(result, Err(WasmError::SecurityViolation(_))));
    }

    #[tokio::test]
    async fn memory_growth_over_the_configured_ceiling_returns_a_limit_error() {
        // Arrange
        let limits = WasmLimits {
            max_memory_bytes: 64 * 1024,
            ..WasmLimits::default()
        };
        let cache = ModuleCache::new(&limits).expect("engine");
        cache
            .validate_abi(MEMORY_GROW_ABI_MODULE, "run", limits.max_memory_bytes)
            .expect("valid ABI");
        let pool = WasmInstancePool::new(cache, limits.clone());

        // Act
        let result = Arc::clone(&pool)
            .execute_json(
                Arc::from(MEMORY_GROW_ABI_MODULE),
                json!({}),
                "run".into(),
                limits,
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;

        // Assert
        assert!(
            matches!(result, Err(WasmError::SecurityViolation(_))),
            "memory growth should map to a security limit error: {result:?}"
        );
    }

    #[tokio::test]
    async fn cancellation_interrupts_a_running_module_before_a_fresh_invocation() {
        // Arrange
        let limits = WasmLimits::default();
        let cache = ModuleCache::new(&limits).expect("engine");
        cache
            .validate_abi(NON_TERMINATING_ABI_MODULE, "run", limits.max_memory_bytes)
            .expect("valid ABI");
        let pool = WasmInstancePool::new(cache, limits.clone());
        let cancellation = Arc::new(CancellationContext::default());
        let task_pool = Arc::clone(&pool);
        let task_cancellation = Arc::clone(&cancellation);
        let task_limits = limits.clone();
        let task = tokio::spawn(async move {
            task_pool
                .execute_json(
                    Arc::from(NON_TERMINATING_ABI_MODULE),
                    json!({"answer": 42}),
                    "run".into(),
                    task_limits,
                    task_cancellation,
                    None,
                )
                .await
        });

        TimeTimeout(Duration::from_secs(2), async {
            while pool.execution.available_permits() != 0 {
                TaskYieldNow().await;
            }
        })
        .await
        .expect("execution started");
        cancellation.cancel();

        // Act
        let cancelled = task.await.expect("worker result");
        let restarted = Arc::clone(&pool)
            .execute_json(
                Arc::from(IDENTITY_ABI_MODULE),
                json!({"answer": 42}),
                "run".into(),
                limits,
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;

        // Assert
        assert!(matches!(cancelled, Err(WasmError::Cancelled)));
        assert_eq!(restarted.expect("fresh instance"), json!({"answer": 42}));
    }

    #[tokio::test]
    async fn non_terminating_module_observes_its_wall_clock_deadline() {
        // Arrange
        let limits = WasmLimits {
            execution_timeout: Duration::from_millis(1),
            ..WasmLimits::default()
        };
        let cache = ModuleCache::new(&limits).expect("engine");
        cache
            .validate_abi(NON_TERMINATING_ABI_MODULE, "run", limits.max_memory_bytes)
            .expect("valid ABI");
        let pool = WasmInstancePool::new(cache, limits.clone());

        // Act
        let result = Arc::clone(&pool)
            .execute_json(
                Arc::from(NON_TERMINATING_ABI_MODULE),
                json!({}),
                "run".into(),
                limits,
                Arc::new(CancellationContext::default()),
                None,
            )
            .await;

        // Assert
        assert!(matches!(result, Err(WasmError::Timeout)));
    }

    #[test]
    fn timeout_to_fuel_is_monotonic() {
        // Arrange
        let limits = WasmLimits::default();

        // Act
        let shorter = limits.fuel_for_timeout(Duration::from_millis(200));
        let longer = limits.fuel_for_timeout(Duration::from_millis(400));

        // Assert
        assert!(shorter < longer);
    }

    #[test]
    fn the_pool_compiles_once_and_uses_fresh_generations() {
        // Arrange
        let limits = WasmLimits::default();
        let cache = ModuleCache::new(&limits).expect("engine");
        let pool = WasmInstancePool::new(cache.clone(), limits);
        let module: &[u8] = &[
            0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60, 0x00, 0x01,
            0x7f, 0x03, 0x02, 0x01, 0x00, 0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00,
            0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x07, 0x0b,
        ];

        // Act
        let first = pool.execute_zero_arg(module, "run").unwrap();
        let second = pool.execute_zero_arg(module, "run").unwrap();
        let compilations = cache.compilation_count();
        let generations = pool.generation_count();

        // Assert
        assert_eq!(first, 7);
        assert_eq!(second, 7);
        assert_eq!(compilations, 1);
        assert_eq!(generations, 2);
    }

    #[test]
    fn limits_validation_and_trap_mapping_cover_boundaries() {
        // Arrange
        let invalid = WasmLimits {
            max_output_bytes: 0,
            ..Default::default()
        };

        // Act
        let validation = invalid.validate();
        let timeout = map_trap(&wasmtime::Trap::OutOfFuel.into(), Some(1));
        let memory_limit = map_trap(&wasmtime::Trap::MemoryOutOfBounds.into(), Some(1));
        let trap = map_trap(&wasmtime::Trap::UnreachableCodeReached.into(), Some(1));

        // Assert
        assert!(validation.is_err());
        assert!(matches!(timeout, WasmError::Timeout));
        assert!(matches!(memory_limit, WasmError::SecurityViolation(_)));
        assert!(matches!(trap, WasmError::WasmTrap(_)));
        assert_eq!(
            WasmLimits::default().fuel_for_timeout(Duration::ZERO),
            1_000
        );
    }

    #[test]
    fn cache_rejects_invalid_and_oversized_modules_and_missing_exports() {
        // Arrange
        let limits = WasmLimits {
            max_module_bytes: 2,
            ..Default::default()
        };
        let cache = ModuleCache::new(&WasmLimits::default()).expect("engine");
        let pool = WasmInstancePool::new(cache.clone(), WasmLimits::default());

        // Act
        let oversized = ModuleCache::new(&limits).expect("engine").compile(b"wasm");
        let invalid = cache.compile(b"not wasm");
        let missing = pool.execute_zero_arg(&[0, 97, 115, 109, 1, 0, 0, 0], "missing");

        // Assert
        assert!(matches!(oversized, Err(WasmError::SecurityViolation(_))));
        assert!(matches!(invalid, Err(WasmError::Compile(_))));
        assert!(matches!(missing, Err(WasmError::MissingExport(_))));
        assert_eq!(cache.cached_modules(), 1);
    }
}
