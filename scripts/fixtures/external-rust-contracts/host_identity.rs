use flektor_sdk::host::ports::{CoreError, EntityAccess, IdGenerator};
use flektor_sdk::plugins::api::{IdempotencySupport, OperatorHandler};

pub type SdkCoreError = CoreError;
pub type SdkEntityAccess = EntityAccess;
pub type SdkPluginIdempotency = IdempotencySupport;
pub type SdkPluginHandler = dyn OperatorHandler;

pub struct AdapterIdGenerator;

impl IdGenerator for AdapterIdGenerator {
    fn new_id(&self) -> String {
        String::from("adapter-id")
    }
}

pub fn host_accepts_adapter(generator: &dyn IdGenerator) -> String {
    generator.new_id()
}

pub fn wire_adapter_to_host(generator: &AdapterIdGenerator) -> String {
    host_accepts_adapter(generator)
}
