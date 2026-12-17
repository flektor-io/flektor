use crate::semantic::extensions::{ExtensionExecutor, ExtensionResolver};
use crate::semantic::kernel::{EffectDispatcher, ExecutionJournal};

pub trait HostRuntime: Send + Sync {
    fn journal(&self) -> &dyn ExecutionJournal;
    fn effects(&self) -> &dyn EffectDispatcher;
    fn extensions(&self) -> &dyn ExtensionResolver;
    fn executor(&self) -> &dyn ExtensionExecutor;
}
