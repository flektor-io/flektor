use flektor_sdk::plugins::api::{ConnectorPackage, ConnectorServices, Invocation, OperatorHandler};
use std::mem::size_of as MemSizeOf;

#[test]
fn plugin_authors_only_need_the_plugin_api_crate() {
    let _ = MemSizeOf::<Invocation>();
    let _ = MemSizeOf::<ConnectorServices>();
    let _: Option<&dyn ConnectorPackage> = None;
    let _: Option<&dyn OperatorHandler> = None;
}
