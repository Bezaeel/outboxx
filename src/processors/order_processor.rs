use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::processors::base_outbox_processor::DynOutboxProcessor;
use crate::core::BezResult;
use crate::domain::outbox_message_entity::OutboxMessageEntity;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderCreated {
    pub id: i32,
    pub name: String,
    pub email: String,
}

pub struct OrderCreatedProcessor {
    payload_type_name: String,
}

impl OrderCreatedProcessor {
    pub fn new() -> Self {
        Self {
            payload_type_name: std::any::type_name::<OrderCreated>().to_string(),
        }
    }
}

impl Default for OrderCreatedProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl DynOutboxProcessor for OrderCreatedProcessor {
    fn can_process(&self, message: &OutboxMessageEntity) -> bool {
        message.payload_type == self.payload_type_name
    }

    fn process(&self, message: &OutboxMessageEntity) -> BezResult<()> {
        // Deserialize payload (like C# JsonSerializer.Deserialize)
        let payload: OrderCreated = match message.deserialize_payload() {
            Ok(p) => p,
            Err(e) => return BezResult::invalid_with_message(
                format!("Unable to deserialize: {}", e),
                None,
            ),
        };

        // Process - this is the only method you really need to implement
        self.process_internal(message.id, payload)
    }
}

impl OrderCreatedProcessor {
    /// The actual processing logic - equivalent to C# ProcessAsync override
    fn process_internal(
        &self,
        message_id: Uuid,
        payload: OrderCreated,
    ) -> BezResult<()>  {
        // Your processing logic here:
        // - Publish to event bus
        // - Call external APIs
        // - Update audit logs
        // etc.
        println!("processing OrderCreated...");

        println!(
            "Published OrderCreated event: id={}, name={}, message_id={}",
            payload.id, payload.name, message_id
        );

        BezResult::success(None)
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

        let result = processor.process(&message);
        assert!(result.is_success());
    }
}
