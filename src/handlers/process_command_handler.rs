use crate::domain::outbox_message_entity::OutboxMessageEntity;
use crate::outbox_repository::OutboxRepository;
use crate::processors::base_outbox_processor::IOutboxProcessor;

/// Result of processing outbox messages
#[derive(Debug)]
pub struct OutboxProcessingResult {
    pub processed_messages_count: usize,
}

impl OutboxProcessingResult {
    pub fn new(count: usize) -> Self {
        Self {
            processed_messages_count: count,
        }
    }
}

/// Command handler for processing top queued messages
pub struct ProcessTopQueuedMessagesCommandHandler<'a, R: OutboxRepository> {
    processors: Vec<&'a dyn IOutboxProcessor>,
    repository: &'a R,
}

impl<'a, R: OutboxRepository> ProcessTopQueuedMessagesCommandHandler<'a, R> {
    pub fn new(processors: Vec<&'a dyn IOutboxProcessor>, repository: &'a R) -> Self {
        Self {
            processors,
            repository,
        }
    }

    /// Executes the outbox processing
    pub fn process_top_queued_messages(&self, count: usize) -> OutboxProcessingResult {
        let mut successful_messages: Vec<OutboxMessageEntity> = Vec::new();
        let mut failed_messages: Vec<OutboxMessageEntity> = Vec::new();
        let mut poisoned_messages: Vec<OutboxMessageEntity> = Vec::new();

        let queued_entries = self.repository.get_top_queued_messages(count);
        let processed_messages_count = queued_entries.len();

        if processed_messages_count == 0 {
            return OutboxProcessingResult::new(0);
        }

        for outbox_message in queued_entries {
            let processor = self.get_processor(&outbox_message);

            match processor {
                None => {
                    poisoned_messages.push(outbox_message);
                }
                Some(p) => {
                    let result = p.process_async(&outbox_message);
                    if result.is_success() {
                        successful_messages.push(outbox_message);
                    } else if result.is_validation_error() {
                        poisoned_messages.push(outbox_message);
                    } else {
                        eprintln!(
                            "Error processing message {}::{} : {:?}",
                            outbox_message.id, outbox_message.payload_type.rsplit("::").next().unwrap(), result.message,
                        );
                        failed_messages.push(outbox_message);
                    }
                }
            }
        }

        if !successful_messages.is_empty() {
            self.repository.complete_published_messages(&successful_messages);
        }

        if !failed_messages.is_empty() {
            self.repository.process_failed_messages(&failed_messages);
        }

        if !poisoned_messages.is_empty() {
            self.repository.mark_as_poisoned(&poisoned_messages);
        }

        println!(
            "Processed {} messages: {} successful, {} failed, {} poisoned",
            processed_messages_count,
            successful_messages.len(),
            failed_messages.len(),
            poisoned_messages.len()
        );

        OutboxProcessingResult::new(processed_messages_count)
    }

    /// Gets the appropriate processor for a message
    fn get_processor(&self, message: &OutboxMessageEntity) -> Option<&dyn IOutboxProcessor> {
        for processor in &self.processors {
            if processor.can_process(message) {
                return Some(*processor);
            }
        }

        eprintln!(
            "No processor found for event. PayloadType: {}",
            message.payload_type
        );
        None
    }
}
