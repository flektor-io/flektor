//! Containment for request-service panics at the engine's HTTP and gRPC boundaries.
//!
//! The layer catches both synchronous dispatch panics and future polling panics, returns a fixed
//! transport error, and records a counter without inspecting or logging the panic payload.

use axum::response::Response as ResponseResponse;
use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use tonic::body::Body as BodyBody;

use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderName, HeaderValue, Response, StatusCode};
use axum::response::IntoResponse;
use futures::future::{Either, Ready, ready};
use pin_project_lite::pin_project;
use tower::{Layer, Service};

#[cfg(feature = "metrics")]
use crate::contracts::telemetry::metrics::names;

#[derive(Clone, Default)]
#[doc(hidden)]
pub struct PanicContainmentLayer {
    counter: PanicCounter,
}

impl PanicContainmentLayer {
    #[doc(hidden)]
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    fn total_panics(&self) -> u64 {
        self.counter.total()
    }
}

impl<S> Layer<S> for PanicContainmentLayer {
    type Service = PanicContainmentService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PanicContainmentService {
            inner,
            counter: self.counter.clone(),
        }
    }
}

#[derive(Clone, Default)]
struct PanicCounter {
    total: Arc<AtomicU64>,
}

impl PanicCounter {
    #[cfg(test)]
    fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    fn record(&self, payload: Box<dyn Any + Send>) {
        self.total.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        metrics::counter!(names::HANDLER_PANICS).increment(1);
        tracing::error!(target: "flektor.panic", "handler panic was contained");
        let _ = catch_unwind(AssertUnwindSafe(|| drop(payload)));
    }
}

#[doc(hidden)]
pub trait PanicResponse {
    fn internal_error() -> Self;
}

impl PanicResponse for ResponseResponse {
    fn internal_error() -> Self {
        (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response()
    }
}

impl PanicResponse for Response<BodyBody> {
    fn internal_error() -> Self {
        let mut response = Response::new(BodyBody::empty());
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
        response.headers_mut().insert(
            HeaderName::from_static("grpc-status"),
            HeaderValue::from_static("13"),
        );
        response.headers_mut().insert(
            HeaderName::from_static("grpc-message"),
            HeaderValue::from_static("internal error"),
        );
        response
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct PanicContainmentService<S> {
    inner: S,
    counter: PanicCounter,
}

impl<S, Request> Service<Request> for PanicContainmentService<S>
where
    S: Service<Request>,
    S::Response: PanicResponse,
    S::Future: Send,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = PanicContainmentFuture<Either<S::Future, Ready<Result<S::Response, S::Error>>>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let future = match catch_unwind(AssertUnwindSafe(|| self.inner.call(request))) {
            Ok(future) => Either::Left(future),
            Err(payload) => {
                self.counter.record(payload);
                Either::Right(ready(Ok(S::Response::internal_error())))
            }
        };
        PanicContainmentFuture::new(future, self.counter.clone())
    }
}

pin_project! {
    #[doc(hidden)]
    pub struct PanicContainmentFuture<F> {
        #[pin]
        future: F,
        counter: PanicCounter,
    }
}

impl<F> PanicContainmentFuture<F> {
    fn new(future: F, counter: PanicCounter) -> Self {
        Self { future, counter }
    }
}

impl<F, ResponseBody, Error> Future for PanicContainmentFuture<F>
where
    F: Future<Output = Result<ResponseBody, Error>>,
    ResponseBody: PanicResponse,
{
    type Output = Result<ResponseBody, Error>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match catch_unwind(AssertUnwindSafe(|| this.future.poll(context))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(result)) => Poll::Ready(result),
            Err(payload) => {
                this.counter.record(payload);
                Poll::Ready(Ok(ResponseBody::internal_error()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tonic::body::Body as BodyBody;

    use axum::Router;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, Response, StatusCode};
    use axum::routing::get;
    use tower::{Layer, ServiceExt, service_fn};

    use crate::transport_impl::panic_containment::PanicContainmentLayer;

    #[tokio::test]
    async fn panicking_connect_json_handler_returns_500_without_panic_message() {
        // Arrange
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let router = Router::new().route(
            "/",
            get(move || {
                let calls = Arc::clone(&handler_calls);
                async move {
                    if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                        panic!("sensitive handler panic");
                    }
                    "ok"
                }
            }),
        );
        let layer = PanicContainmentLayer::new();
        let service = layer.layer(router);

        // Act
        let failed = service
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let failed_status = failed.status();
        let failed_body = to_bytes(failed.into_body(), 1024).await.unwrap();
        let served = service
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();

        // Assert
        assert_eq!(failed_status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(failed_body.as_ref(), b"internal error");
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(layer.total_panics(), 1);
    }

    #[tokio::test]
    async fn panicking_grpc_handler_returns_internal_error_and_service_keeps_serving() {
        // Arrange
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let service = service_fn(move |_request: Request<()>| {
            let calls = Arc::clone(&handler_calls);
            async move {
                if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    panic!("sensitive grpc panic");
                }
                Ok::<_, Infallible>(Response::new(BodyBody::empty()))
            }
        });
        let layer = PanicContainmentLayer::new();
        let service = layer.layer(service);

        // Act
        let failed = service.clone().oneshot(Request::new(())).await.unwrap();
        let served = service.oneshot(Request::new(())).await.unwrap();

        // Assert
        assert_eq!(failed.headers()["grpc-status"], "13");
        assert_eq!(failed.headers()["grpc-message"], "internal error");
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(layer.total_panics(), 1);
    }

    #[tokio::test]
    async fn panic_containment_increments_the_panic_counter_once_per_panic() {
        // Arrange
        let layer = PanicContainmentLayer::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let service = service_fn(move |_request: Request<()>| {
            let calls = Arc::clone(&handler_calls);
            async move {
                let should_panic = calls.fetch_add(1, Ordering::Relaxed) == 0;
                if should_panic {
                    panic!("counter fixture");
                }
                Ok::<_, Infallible>(Response::new(BodyBody::empty()))
            }
        });
        let service = layer.layer(service);

        // Act
        let _response = service.oneshot(Request::new(())).await.unwrap();

        // Assert
        assert_eq!(layer.total_panics(), 1);
    }
}
