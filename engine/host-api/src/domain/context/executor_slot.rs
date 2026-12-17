use std::future::Future;
use std::pin::Pin;

pub trait ExecutorSlot: Send + Sync {
    fn suspend(&self);
    fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
    fn ensure_held(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}
