use std::sync::Arc;

use crate::outbox_message_entity::OutboxMessageEntity;

/// Repository trait for outbox persistence
pub trait OutboxRepository: Send + Sync {
    /// Gets top queued messages from the outbox
    fn get_top_queued_messages(&self, count: usize) -> Vec<OutboxMessageEntity>;

    /// Marks messages as completed after successful processing
    fn complete_published_messages(&self, messages: &[OutboxMessageEntity]);

    /// Marks messages as poisoned (no processor found or validation failed)
    fn mark_as_poisoned(&self, messages: &[OutboxMessageEntity]);

    /// Processes failed messages (requeue or mark as exceeded)
    fn process_failed_messages(&self, messages: &[OutboxMessageEntity]);

    /// Enqueues a new message to the outbox
    fn enqueue_message(&self, message: OutboxMessageEntity);
    
    fn enqueue_many(&self, messages: Vec<OutboxMessageEntity>) {
        for message in messages {
            self.enqueue_message(message);
        }
    }
}

/// In-memory implementation for testing/demo purposes
pub struct InMemoryOutboxRepository {
    messages: std::sync::RwLock<Vec<OutboxMessageEntity>>,
}

impl InMemoryOutboxRepository {
    pub fn new() -> Self {
        Self {
            messages: std::sync::RwLock::new(Vec::new()),
        }
    }

    pub fn with_messages(messages: Vec<OutboxMessageEntity>) -> Self {
        Self {
            messages: std::sync::RwLock::new(messages),
        }
    }
}

impl Default for InMemoryOutboxRepository {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboxRepository for InMemoryOutboxRepository {
    fn get_top_queued_messages(&self, count: usize) -> Vec<OutboxMessageEntity> {
        let messages = self.messages.read().unwrap();
        messages
            .iter()
            .filter(|m| m.status == crate::outbox_message_entity::OutboxMessageStatus::Queued)
            .take(count)
            .cloned()
            .collect()
    }

    fn complete_published_messages(&self, completed: &[OutboxMessageEntity]) {
        let mut messages = self.messages.write().unwrap();
        for completed_msg in completed {
            if let Some(msg) = messages.iter_mut().find(|m| m.id == completed_msg.id) {
                msg.complete();
            }
        }
    }

    fn mark_as_poisoned(&self, poisoned: &[OutboxMessageEntity]) {
        let mut messages = self.messages.write().unwrap();
        for poisoned_msg in poisoned {
            if let Some(msg) = messages.iter_mut().find(|m| m.id == poisoned_msg.id) {
                msg.poison();
            }
        }
    }

    fn process_failed_messages(&self, failed: &[OutboxMessageEntity]) {
        let mut messages = self.messages.write().unwrap();
        for failed_msg in failed {
            if let Some(msg) = messages.iter_mut().find(|m| m.id == failed_msg.id) {
                msg.fail_or_requeue();
            }
        }
    }

    fn enqueue_message(&self, message: OutboxMessageEntity) {
        let mut messages = self.messages.write().unwrap();
        messages.push(message);
    }
}

/// Blanket implementation for Arc<T> where T: OutboxRepository
impl<T: OutboxRepository> OutboxRepository for Arc<T> {
    fn get_top_queued_messages(&self, count: usize) -> Vec<OutboxMessageEntity> {
        (**self).get_top_queued_messages(count)
    }

    fn complete_published_messages(&self, messages: &[OutboxMessageEntity]) {
        (**self).complete_published_messages(messages)
    }

    fn mark_as_poisoned(&self, messages: &[OutboxMessageEntity]) {
        (**self).mark_as_poisoned(messages)
    }

    fn process_failed_messages(&self, messages: &[OutboxMessageEntity]) {
        (**self).process_failed_messages(messages)
    }

    fn enqueue_message(&self, message: OutboxMessageEntity) {
        (**self).enqueue_message(message)
    }
}

