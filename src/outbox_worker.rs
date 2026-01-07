use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

use crate::handlers::ProcessTopQueuedMessagesCommandHandler;
use crate::processors::base_outbox_processor::IOutboxProcessor;
use crate::repository::outbox_repository::OutboxRepository;

/// Configuration for the outbox worker service
pub struct OutboxWorkerConfig {
    /// Number of messages to fetch per batch
    pub batch_size: usize,
    /// Polling interval when messages are found
    pub poll_interval: Duration,
    /// Polling interval when no messages are found (can be longer to reduce DB load)
    pub idle_interval: Duration,
}

impl Default for OutboxWorkerConfig {
    fn default() -> Self {
        Self {
            batch_size: 10,
            poll_interval: Duration::from_millis(100),
            idle_interval: Duration::from_secs(1),
        }
    }
}

impl OutboxWorkerConfig {
    pub fn new(batch_size: usize, poll_interval: Duration, idle_interval: Duration) -> Self {
        Self {
            batch_size,
            poll_interval,
            idle_interval,
        }
    }
}

/// Worker service that continuously processes outbox messages
pub struct OutboxWorkerService<R: OutboxRepository + Send + Sync + 'static> {
    processors: Vec<Box<dyn IOutboxProcessor>>,
    repository: Arc<R>,
    config: OutboxWorkerConfig,
}

impl<R: OutboxRepository + Send + Sync + 'static> OutboxWorkerService<R> {
    pub fn new(
        processors: Vec<Box<dyn IOutboxProcessor>>,
        repository: Arc<R>,
        config: OutboxWorkerConfig,
    ) -> Self {
        Self {
            processors,
            repository,
            config,
        }
    }

    /// Starts the worker service and runs until shutdown signal is received
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        println!("Outbox worker service started");
        println!(
            "Config: batch_size={}, poll_interval={:?}, idle_interval={:?}",
            self.config.batch_size, self.config.poll_interval, self.config.idle_interval
        );

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        println!("Shutdown signal received, stopping worker...");
                        break;
                    }
                }
                _ = self.process_batch() => {}
            }
        }

        println!("Outbox worker service stopped");
    }

    async fn process_batch(&self) {
        let processor_refs: Vec<&dyn IOutboxProcessor> =
            self.processors.iter().map(|p| p.as_ref()).collect();

        let handler =
            ProcessTopQueuedMessagesCommandHandler::new(processor_refs, self.repository.as_ref());

        let result = handler.process_top_queued_messages(self.config.batch_size);

        // Use shorter interval if we processed messages (likely more waiting)
        // Use longer idle interval if no messages found
        let sleep_duration = if result.processed_messages_count > 0 {
            self.config.poll_interval
        } else {
            self.config.idle_interval
        };

        tokio::time::sleep(sleep_duration).await;
    }
}
