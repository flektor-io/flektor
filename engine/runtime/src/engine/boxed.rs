use std::pin::Pin;

/// Boxes the future that `build` returns, in a stack frame that ends before the caller polls it.
///
/// `Box::pin(future)` builds the future on the stack of the caller and moves it afterwards. Without
/// optimization the caller keeps room for every such future in its own frame, also for the branches
/// that it does not take. The job path nests several of those frames, which exhausted the 2 MiB
/// stack of a Tokio worker in a debug build.
#[inline(never)]
pub(crate) fn boxed<F>(build: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(build())
}
