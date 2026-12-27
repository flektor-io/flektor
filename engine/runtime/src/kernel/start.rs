use crate::domain::context::NodeContext;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::WorkflowDocument;
use crate::kernel::{Backend, ExecutionResult, KernelError, StartOptions, engine_start_options};

pub(crate) async fn handle_start(
    backend: &Backend,
    ctx: &NodeContext,
    definition: WorkflowDocument,
    event: JsonMap,
    context: JsonMap,
    options: StartOptions,
) -> Result<ExecutionResult, KernelError> {
    match backend {
        Backend::Durable(engine) => {
            let snapshot = engine
                .start_view_with_options(
                    ctx,
                    definition.clone(),
                    event,
                    context,
                    engine_start_options(options),
                )
                .await?;
            let execution = snapshot.execution.clone();
            Ok(ExecutionResult::Started {
                execution,
                snapshot: Box::new(snapshot),
            })
        }
        Backend::InProcess(runner) => {
            let result = runner.run(ctx, definition, event, context).await?;
            Ok(ExecutionResult::Finished(Box::new(result)))
        }
    }
}
