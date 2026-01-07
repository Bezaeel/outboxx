use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::core::BezResult;
use crate::domain::outbox_message_entity::OutboxMessageEntity;
use crate::processors::base_outbox_processor::{BaseOutboxProcessor, IOutboxProcessor};
use crate::ValidationError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderCreated {
    pub id: i32,
    pub name: String,
    pub email: String,
}

pub struct OrderCreatedProcessor {
    base: BaseOutboxProcessor<OrderCreated>,
}

impl OrderCreatedProcessor {
    pub fn new() -> Self {
        Self {
            base: BaseOutboxProcessor::new(),
        }
    }

    fn process_func(&self, message_id: Uuid, payload: OrderCreated) -> BezResult<()> {
        // poison messages when validations fail, cannot be retried
        if payload.email.is_empty() {
            return BezResult::invalid(Some(ValidationError { errors: vec!["email is required".to_string()] }));
        }
        
        println!(
            "Published OrderCreated event: id={}, name={}, message_id={}",
            payload.id, payload.name, message_id
        );
        BezResult::success(None)
    }
}

impl Default for OrderCreatedProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl IOutboxProcessor for OrderCreatedProcessor {
    fn can_process(&self, message: &OutboxMessageEntity) -> bool {
        self.base.can_process(message)
    }

    fn process_async(&self, message: &OutboxMessageEntity) -> BezResult<()> {
        self.base.process_async(message, |id, payload| {
            self.process_func(id, payload)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_order_processor_can_process() {
        let processor = OrderCreatedProcessor::new();
        let order = OrderCreated {
            id: 1,
            name: "Test Order".to_string(),
            email: "test@example.com".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&order);

        assert!(processor.can_process(&message));
    }

    #[test]
    fn test_order_processor_process() {
        let processor = OrderCreatedProcessor::new();
        let order = OrderCreated {
            id: 1,
            name: "Test Order".to_string(),
            email: "test@example.com".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&order);

        let result = processor.process_async(&message);
        assert!(result.is_success());
    }

    #[test]
    fn test_order_processor_process_invalid_email() {
        let processor = OrderCreatedProcessor::new();
        let order = OrderCreated {
            id: 1,
            name: "Test Order".to_string(),
            email: "".to_string(),
        };

        let result = processor.process_async(&OutboxMessageEntity::enqueue(&order));
        assert!(result.is_error());
    }
}
