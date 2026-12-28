//! Loom model of concurrent enqueue and receive on the execution-fair volatile queue.

use loom::sync::{Arc, Mutex};
use loom::thread;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Job {
    execution: u8,
    sequence: u8,
}

#[derive(Default)]
struct ExecutionQueue {
    execution: u8,
    jobs: VecDeque<Job>,
}

#[derive(Default)]
struct QueueState {
    executions: VecDeque<ExecutionQueue>,
}

impl QueueState {
    fn enqueue(&mut self, job: Job) {
        if let Some(queue) = self
            .executions
            .iter_mut()
            .find(|queue| queue.execution == job.execution)
        {
            queue.jobs.push_back(job);
        } else {
            self.executions.push_back(ExecutionQueue {
                execution: job.execution,
                jobs: VecDeque::from([job]),
            });
        }
    }

    fn receive(&mut self) -> Option<Job> {
        let queue = self.executions.front_mut()?;
        let job = queue.jobs.pop_front()?;
        if queue.jobs.is_empty() {
            self.executions.pop_front();
        }
        Some(job)
    }
}

#[test]
fn loom_concurrent_enqueue_and_receive_delivers_each_execution_in_fifo_order() {
    loom::model(|| {
        let queue = Arc::new(Mutex::new(QueueState::default()));
        let delivered = Arc::new(Mutex::new(Vec::with_capacity(6)));

        let producers = (0..2)
            .map(|execution| {
                let queue = Arc::clone(&queue);
                thread::spawn(move || {
                    for sequence in 0..3 {
                        queue.lock().expect("queue lock").enqueue(Job {
                            execution,
                            sequence,
                        });
                    }
                })
            })
            .collect::<Vec<_>>();

        let receiving_queue = Arc::clone(&queue);
        let receiving_delivered = Arc::clone(&delivered);
        let receiver = thread::spawn(move || {
            for _ in 0..6 {
                loop {
                    let next = receiving_queue.lock().expect("queue lock").receive();
                    if let Some(job) = next {
                        receiving_delivered.lock().expect("delivery lock").push(job);
                        break;
                    }
                    thread::yield_now();
                }
            }
        });

        for producer in producers {
            producer.join().expect("producer thread");
        }
        receiver.join().expect("receiver thread");

        let delivered = delivered.lock().expect("delivery lock");
        assert_eq!(delivered.len(), 6, "delivered jobs: {delivered:?}");
        for execution in 0..2 {
            let sequence = delivered
                .iter()
                .filter(|job| job.execution == execution)
                .map(|job| job.sequence)
                .collect::<Vec<_>>();
            assert_eq!(sequence, [0, 1, 2]);
        }
        assert!(queue.lock().expect("queue lock").executions.is_empty());
    });
}
