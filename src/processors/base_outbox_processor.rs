use crate::domain::outbox_message_entity::OutboxMessageEntity;
use crate::core::bez_result::BezResult;

/// Trait for dynamic dispatch of outbox processors
pub trait DynOutboxProcessor: Send + Sync {
    fn can_process(&self, message: &OutboxMessageEntity) -> bool;
    fn process(&self, message: &OutboxMessageEntity) -> BezResult<()>;
}