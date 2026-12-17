use super::*;
use crate::telemetry::Metrics;
use chrono::{DateTime, Utc};

pub struct VolatileHumanTaskStore {
    tasks: Mutex<BTreeMap<(ExecutionRef, String), HumanTaskRef>>,
    queue: Option<Arc<VolatileJobQueue>>,
    clock: Arc<dyn Clock>,
}

impl VolatileHumanTaskStore {
    pub fn new() -> Arc<Self> {
        Self::new_with_queue(VolatileJobQueue::new(64), None)
    }

    pub fn new_with_queue(
        queue: Arc<VolatileJobQueue>,
        clock: Option<Arc<dyn Clock>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            tasks: Mutex::new(BTreeMap::new()),
            queue: Some(queue),
            clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
        })
    }

    pub fn record(&self, execution: &ExecutionRef, task_id: &str) -> Option<HumanTaskRef> {
        self.tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(execution.clone(), task_id.to_owned()))
            .cloned()
    }

    fn update_task<F>(
        &self,
        execution: &ExecutionRef,
        task_id: &str,
        update: F,
    ) -> Result<HumanTaskReceipt, CoreError>
    where
        F: FnOnce(&mut HumanTaskRef, DateTime<Utc>) -> Result<HumanTaskReceipt, CoreError>,
    {
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        let task = tasks
            .get_mut(&(execution.clone(), task_id.to_owned()))
            .ok_or(CoreError::HumanTaskNotFound)?;
        let now = self.clock.now();
        let receipt = update(task, now)?;
        Metrics::human_task_settled(task, &receipt, now);
        Ok(receipt)
    }
}

#[async_trait]
impl HumanTaskPort for VolatileHumanTaskStore {
    async fn create_task(
        &self,
        _context: &NodeContext,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
    ) -> Result<HumanTaskRef, CoreError> {
        let task = HumanTaskRef::new(execution.clone(), node_id, spec, self.clock.now())?;
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = tasks
            .entry((execution, spec.task_id.clone()))
            .or_insert(task);
        Ok(entry.clone())
    }

    async fn await_task(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _task_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn complete_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(execution, task_id, |task, now| {
            let input = task.spec.canonicalize_input(&completion.input)?;
            task.complete(input, completion.principal, now)
        })
    }

    async fn reject_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(execution, task_id, |task, now| {
            let input = task.spec.canonicalize_input(&completion.input)?;
            task.reject(input, completion.reason, completion.principal, now)
        })
    }

    async fn expire_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(execution, task_id, |task, now| task.expire(now))
    }

    async fn cancel_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.update_task(execution, task_id, |task, now| task.cancel(reason, now))
    }

    async fn peek_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<Option<HumanTaskView>, CoreError> {
        Ok(self
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(execution.clone(), task_id.to_owned()))
            .map(HumanTaskRef::view))
    }

    async fn list_tasks(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        let _ = &self.queue;
        Ok(self
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|((owner, _), _)| owner == execution)
            .map(|(_, task)| task.view())
            .collect())
    }
}
