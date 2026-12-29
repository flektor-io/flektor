use std::any::Any;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;

pub async fn guarded<F, T, E>(future: F) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
    E: From<PanicPayload>,
{
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(result) => result,
        Err(payload) => Err(E::from(PanicPayload(describe(payload)))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanicPayload(pub String);

impl Display for PanicPayload {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(&self.0)
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Consume the panic payload at the containment boundary after extracting its message"
)]
fn describe(payload: Box<dyn Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|value| (*value).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panic without a message".into())
}

pub fn panic_strategy_is_unwind() -> bool {
    cfg!(panic = "unwind")
}

#[cfg(test)]
mod tests {
    use crate::execute::panic::{PanicPayload, guarded, panic_strategy_is_unwind};
    use std::panic::panic_any as PanicPanicAny;
    use std::sync::{Arc, Mutex};

    #[derive(Debug, PartialEq, Eq)]
    struct TestError(String);

    impl From<PanicPayload> for TestError {
        fn from(payload: PanicPayload) -> Self {
            Self(payload.0)
        }
    }

    async fn ok(value: u8) -> Result<u8, TestError> {
        Ok(value)
    }

    #[tokio::test]
    async fn a_panic_becomes_an_error_with_its_message() {
        let literal = guarded::<_, u8, TestError>(async { panic!("boom") }).await;
        assert_eq!(literal, Err(TestError("boom".into())));

        let interpolated = guarded::<_, u8, TestError>(async { panic!("boom {}", 42) }).await;
        assert_eq!(interpolated, Err(TestError("boom 42".into())));

        let owned =
            guarded::<_, u8, TestError>(async { PanicPanicAny(String::from("owned boom")) }).await;
        assert_eq!(owned, Err(TestError("owned boom".into())));

        let untyped = guarded::<_, u8, TestError>(async { PanicPanicAny(42_u32) }).await;
        assert_eq!(untyped, Err(TestError("panic without a message".into())));
    }

    #[tokio::test]
    async fn a_healthy_result_passes_through_untouched() {
        assert_eq!(guarded::<_, u8, TestError>(ok(7)).await, Ok(7));

        let failed = guarded::<_, u8, TestError>(async { Err(TestError("plain".into())) }).await;
        assert_eq!(failed, Err(TestError("plain".into())));
    }

    #[tokio::test]
    async fn a_panic_does_not_poison_state_the_executor_never_locked() {
        let kernel_state = Arc::new(Mutex::new(vec!["before"]));
        let result = guarded::<_, u8, TestError>(async { panic!("inside") }).await;
        assert!(result.is_err());

        let mut guard = kernel_state.lock().expect("the mutex is not poisoned");
        guard.push("after");
        assert_eq!(*guard, ["before", "after"]);
    }

    #[test]
    fn this_build_unwinds_on_panic() {
        assert!(
            panic_strategy_is_unwind(),
            "the panic isolation needs panic = \"unwind\""
        );
    }
}
