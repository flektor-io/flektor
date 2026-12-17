use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flektor_host::plugin_host::wasm::{
    CapabilityBindings, CapabilityPolicy, ClockCapability, ComponentHost, InvocationContext,
    LoadedComponent, WasmComponentError, WasmComponentLimits, WasmComponentManifest,
};
use sha2::{Digest, Sha256};

struct HostComponentFixture;

struct TestClock;

impl ClockCapability for TestClock {
    fn now(&self) -> String {
        String::new()
    }
}

impl HostComponentFixture {
    fn fixture_path() -> PathBuf {
        env::var_os("FLEKTOR_WASM_FIXTURE_COMPONENT")
            .expect("run scripts/tests/test_wasm_guest_fixture.sh")
            .into()
    }

    fn invocation_context() -> InvocationContext {
        InvocationContext {
            execution_id: "execution-fixture".into(),
            invocation_id: "invocation-fixture".into(),
            workflow_id: "workflow-fixture".into(),
            version: "1.0.0".into(),
            namespace: "test".into(),
            environment: "test".into(),
            idempotency_key: "fixture-key".into(),
            deadline_at: None,
            extension_state: "{}".into(),
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
            operator_kind: String::new(),
            secret_handles: Vec::new(),
        }
    }

    fn manifest(bytes: &[u8]) -> WasmComponentManifest {
        Self::manifest_with_capabilities(bytes, &[])
    }

    fn manifest_with_capabilities(bytes: &[u8], capabilities: &[&str]) -> WasmComponentManifest {
        WasmComponentManifest {
            package_id: "flektor.reference-guest".into(),
            package_version: "1.0.0".into(),
            capabilities: capabilities.iter().map(|value| (*value).into()).collect(),
            permissions: capabilities.iter().map(|value| (*value).into()).collect(),
            sha256: hex::encode(Sha256::digest(bytes)),
            wit_package: "flektor:node".into(),
            wit_version: "1.0.0".into(),
        }
    }

    async fn loaded_host(mut limits: WasmComponentLimits) -> (ComponentHost, LoadedComponent) {
        let bytes = fs::read(Self::fixture_path()).expect("read component fixture");
        let host = ComponentHost::new({
            limits.max_component_bytes = limits.max_component_bytes.max(bytes.len());
            limits
        })
        .expect("construct Wasmtime component host");
        let component = host
            .load_async(bytes.clone(), Self::manifest(&bytes))
            .await
            .expect("load component asynchronously");
        (host, component)
    }

    async fn loaded_host_with_clock(
        mut limits: WasmComponentLimits,
        capabilities: &[&str],
    ) -> (ComponentHost, LoadedComponent) {
        let bytes = fs::read(Self::fixture_path()).expect("read component fixture");
        limits.max_component_bytes = limits.max_component_bytes.max(bytes.len());
        let host = ComponentHost::new_with_policy_and_bindings(
            limits,
            CapabilityPolicy::allow(capabilities.iter().copied()),
            CapabilityBindings::default().with_clock(Arc::new(TestClock)),
        )
        .expect("construct Wasmtime component host");
        let component = host
            .load_async(
                bytes.clone(),
                Self::manifest_with_capabilities(&bytes, capabilities),
            )
            .await
            .expect("load component asynchronously");
        (host, component)
    }

    fn component_with_exact_size(bytes: &[u8], target_size: usize) -> Vec<u8> {
        let name = b"flektor-benchmark";
        let fixed_payload_size = Self::leb128_size(name.len()) + name.len();
        for header_size in 1..=5 {
            let payload_size = target_size
                .checked_sub(bytes.len() + 1 + header_size)
                .expect("target component size exceeds the guest fixture size");
            if Self::leb128_size(payload_size) != header_size || payload_size < fixed_payload_size {
                continue;
            }
            let mut component = Vec::with_capacity(target_size);
            component.extend_from_slice(bytes);
            component.push(0);
            Self::push_leb128(payload_size, &mut component);
            Self::push_leb128(name.len(), &mut component);
            component.extend_from_slice(name);
            component.resize(target_size, 0);
            return component;
        }
        panic!("could not encode a component section of exactly {target_size} bytes");
    }

    fn push_leb128(mut value: usize, output: &mut Vec<u8>) {
        loop {
            let mut byte = (value & 0x7f) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }
            output.push(byte);
            if value == 0 {
                return;
            }
        }
    }

    fn leb128_size(mut value: usize) -> usize {
        let mut size = 1;
        while value >= 0x80 {
            value >>= 7;
            size += 1;
        }
        size
    }
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn wasmtime_48_executes_the_wit_guest_and_preserves_guest_errors() {
    // Arrange
    let bytes = fs::read(HostComponentFixture::fixture_path()).expect("read component fixture");
    let host = ComponentHost::new(WasmComponentLimits::default()).expect("construct host");
    let loaded = host
        .load_async(bytes.clone(), HostComponentFixture::manifest(&bytes))
        .await
        .expect("load component asynchronously");

    // Act
    let output = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect("execute WIT guest");
    let output: serde_json::Value = serde_json::from_str(&output).expect("guest JSON result");
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"reject":true}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("guest rejection is preserved");

    // Assert
    assert_eq!(output["outcome"], "complete");
    assert_eq!(output["output"]["guest"], "flektor-reference");
    assert_eq!(output["output"]["input"]["value"], 42);
    assert!(
        matches!(error, WasmComponentError::GuestFailure(message) if message == "fixture rejection")
    );
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn one_wit_guest_receives_the_selected_operator_kind() {
    // Arrange
    let (host, component) = HostComponentFixture::loaded_host(WasmComponentLimits::default()).await;
    let mut alpha_context = HostComponentFixture::invocation_context();
    alpha_context.operator_kind = "ACME:ALPHA".into();
    let mut beta_context = HostComponentFixture::invocation_context();
    beta_context.operator_kind = "ACME:BETA".into();

    // Act
    let alpha = host
        .execute_with_posture(&component, "{}", alpha_context, false)
        .await
        .expect("alpha dispatch");
    let beta = host
        .execute_with_posture(&component, "{}", beta_context, false)
        .await
        .expect("beta dispatch");
    let alpha: serde_json::Value = serde_json::from_str(&alpha).expect("alpha JSON");
    let beta: serde_json::Value = serde_json::from_str(&beta).expect("beta JSON");

    // Assert
    assert_eq!(alpha["output"]["operatorKind"], "ACME:ALPHA");
    assert_eq!(beta["output"]["operatorKind"], "ACME:BETA");
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn wasmtime_48_enforces_component_input_and_output_limits() {
    // Arrange
    let (input_limited, input_component) = HostComponentFixture::loaded_host(WasmComponentLimits {
        max_input_bytes: 4,
        ..WasmComponentLimits::default()
    })
    .await;
    let (output_limited, output_component) =
        HostComponentFixture::loaded_host(WasmComponentLimits {
            max_output_bytes: 1,
            ..WasmComponentLimits::default()
        })
        .await;

    // Act
    let input_error = input_limited
        .execute_with_posture(
            &input_component,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("oversized input must be rejected");
    let output_error = output_limited
        .execute_with_posture(
            &output_component,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("oversized output must be rejected");
    let healthy_input_host = input_limited
        .execute_with_posture(
            &input_component,
            "{}",
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let healthy_output_host = output_limited
        .execute_with_posture(
            &output_component,
            r#"{"returnSize":0}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(matches!(input_error, WasmComponentError::InputTooLarge));
    assert!(matches!(output_error, WasmComponentError::OutputTooLarge));
    assert!(healthy_input_host.is_ok());
    assert_eq!(
        healthy_output_host.expect("empty output is within the limit"),
        ""
    );
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn infinite_loop_guest_is_cut_by_fuel_with_the_typed_error() {
    // Arrange
    let execution_timeout = Duration::from_secs(3);
    let (host, loaded) = HostComponentFixture::loaded_host(WasmComponentLimits {
        fuel_per_execution: 100_000,
        execution_timeout,
        ..WasmComponentLimits::default()
    })
    .await;
    let started = Instant::now();

    // Act
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"burn":18446744073709551615}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("fuel must stop the guest loop");
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(matches!(error, WasmComponentError::FuelExhausted));
    assert!(healthy.is_ok());
    assert!(started.elapsed() <= execution_timeout + Duration::from_millis(270));
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn infinite_loop_guest_is_cut_by_epoch_when_the_executor_is_blocked() {
    // Arrange
    let execution_timeout = Duration::from_millis(500);
    let (host, loaded) = HostComponentFixture::loaded_host(WasmComponentLimits {
        fuel_per_execution: u64::MAX,
        execution_timeout,
        ..WasmComponentLimits::default()
    })
    .await;
    let started = Instant::now();

    // Act
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"spin":true}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("epoch ticks must interrupt a guest that does not yield");
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(
        matches!(error, WasmComponentError::Timeout),
        "unexpected deadline error: {error:?}"
    );
    assert!(healthy.is_ok());
    assert!(started.elapsed() <= execution_timeout + Duration::from_millis(270));
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn host_call_loop_guest_is_cut_by_the_execution_deadline() {
    // Arrange
    let execution_timeout = Duration::from_millis(500);
    let (host, loaded) = HostComponentFixture::loaded_host_with_clock(
        WasmComponentLimits {
            fuel_per_execution: u64::MAX,
            execution_timeout,
            ..WasmComponentLimits::default()
        },
        &["clock"],
    )
    .await;
    let started = Instant::now();

    // Act
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"hostCallLoop":true}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("deadline must stop repeated host calls");
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(
        matches!(error, WasmComponentError::Timeout),
        "unexpected host-call deadline error: {error:?}"
    );
    assert!(healthy.is_ok());
    assert!(started.elapsed() <= execution_timeout + Duration::from_millis(270));
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn growing_allocation_is_cut_by_the_memory_limiter() {
    // Arrange
    let execution_timeout = Duration::from_secs(3);
    let (host, loaded) = HostComponentFixture::loaded_host(WasmComponentLimits {
        max_memory_bytes: 32 * 1024 * 1024,
        fuel_per_execution: u64::MAX,
        execution_timeout,
        ..WasmComponentLimits::default()
    })
    .await;
    let started = Instant::now();

    // Act
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"grow":true}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("memory growth beyond the configured limit must trap");
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(matches!(error, WasmComponentError::Trap(category) if category == "memory_limit"));
    assert!(healthy.is_ok());
    assert!(started.elapsed() <= execution_timeout + Duration::from_millis(270));
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn deep_recursion_is_cut_by_the_wasm_stack_limit() {
    // Arrange
    let execution_timeout = Duration::from_secs(3);
    let (host, loaded) = HostComponentFixture::loaded_host(WasmComponentLimits {
        max_wasm_stack: 64 * 1024,
        fuel_per_execution: u64::MAX,
        execution_timeout,
        ..WasmComponentLimits::default()
    })
    .await;
    let started = Instant::now();

    // Act
    let error = host
        .execute_with_posture(
            &loaded,
            r#"{"deepRecursion":true}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await
        .expect_err("deep recursion must trap");
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(matches!(error, WasmComponentError::Trap(category) if category == "stack_limit"));
    assert!(healthy.is_ok());
    assert!(started.elapsed() <= execution_timeout + Duration::from_millis(270));
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn component_size_limit_accepts_the_maximum_and_rejects_one_byte_more() {
    // Arrange
    const MAX_COMPONENT_BYTES: usize = 16 * 1024 * 1024;
    let bytes = fs::read(HostComponentFixture::fixture_path()).expect("read component fixture");
    let maximum = HostComponentFixture::component_with_exact_size(&bytes, MAX_COMPONENT_BYTES);
    let oversized =
        HostComponentFixture::component_with_exact_size(&bytes, MAX_COMPONENT_BYTES + 1);
    let host = ComponentHost::new(WasmComponentLimits {
        max_component_bytes: MAX_COMPONENT_BYTES,
        ..WasmComponentLimits::default()
    })
    .expect("construct host with the component size limit");

    // Act
    let loaded = host
        .load(&maximum, HostComponentFixture::manifest(&maximum))
        .expect("maximum-size component loads");
    let rejected = host.load(&oversized, HostComponentFixture::manifest(&oversized));
    let healthy = host
        .execute_with_posture(
            &loaded,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(matches!(
        rejected,
        Err(WasmComponentError::ComponentTooLarge)
    ));
    assert!(healthy.is_ok());
}

#[tokio::test]
#[ignore = "run through scripts/tests/test_wasm_guest_fixture.sh"]
async fn input_and_output_at_the_limit_pass_and_one_byte_more_is_rejected() {
    // Arrange
    const MAX_PAYLOAD_BYTES: usize = 2 * 1024 * 1024;
    let input_prefix = r#"{"payload":""#;
    let input_suffix = "\"}";
    let payload = "a".repeat(MAX_PAYLOAD_BYTES - input_prefix.len() - input_suffix.len());
    let exact_input = format!("{input_prefix}{payload}{input_suffix}");
    let oversized_input = format!("{exact_input} ");
    let (input_host, input_component) = HostComponentFixture::loaded_host(WasmComponentLimits {
        max_input_bytes: MAX_PAYLOAD_BYTES,
        max_output_bytes: MAX_PAYLOAD_BYTES + 1024,
        fuel_per_execution: u64::MAX,
        ..WasmComponentLimits::default()
    })
    .await;
    let (output_host, output_component) = HostComponentFixture::loaded_host(WasmComponentLimits {
        max_output_bytes: MAX_PAYLOAD_BYTES,
        fuel_per_execution: u64::MAX,
        ..WasmComponentLimits::default()
    })
    .await;

    // Act
    let exact_input_result = input_host
        .execute_with_posture(
            &input_component,
            &exact_input,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let oversized_input_result = input_host
        .execute_with_posture(
            &input_component,
            &oversized_input,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let healthy_input = input_host
        .execute_with_posture(
            &input_component,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let exact_output_result = output_host
        .execute_with_posture(
            &output_component,
            &format!(r#"{{"returnSize":{MAX_PAYLOAD_BYTES}}}"#),
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let oversized_output_result = output_host
        .execute_with_posture(
            &output_component,
            &format!(r#"{{"returnSize":{}}}"#, MAX_PAYLOAD_BYTES + 1),
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;
    let healthy = output_host
        .execute_with_posture(
            &output_component,
            r#"{"value":42}"#,
            HostComponentFixture::invocation_context(),
            false,
        )
        .await;

    // Assert
    assert!(
        exact_input_result.is_ok(),
        "exact-size input failed: {exact_input_result:?}"
    );
    assert!(matches!(
        oversized_input_result,
        Err(WasmComponentError::InputTooLarge)
    ));
    assert!(healthy_input.is_ok());
    assert_eq!(
        exact_output_result.expect("maximum output passes").len(),
        MAX_PAYLOAD_BYTES
    );
    assert!(matches!(
        oversized_output_result,
        Err(WasmComponentError::OutputTooLarge)
    ));
    assert!(healthy.is_ok());
}
