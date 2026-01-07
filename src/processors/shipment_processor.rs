use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::core::BezResult;
use crate::domain::outbox_message_entity::OutboxMessageEntity;
use crate::processors::base_outbox_processor::{BaseOutboxProcessor, IOutboxProcessor};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipmentDispatched {
    pub id: i32,
    pub tracking_number: String,
}

pub struct ShipmentDispatchedProcessor {
    base: BaseOutboxProcessor<ShipmentDispatched>,
}

impl ShipmentDispatchedProcessor {
    pub fn new() -> Self {
        Self {
            base: BaseOutboxProcessor::new(),
        }
    }

    fn process_func(&self, message_id: Uuid, payload: ShipmentDispatched) -> BezResult<()> {
        // fail messages, this can be retried.
        if payload.tracking_number.is_empty() {
            return BezResult::error(Some(vec!["tracking_number is required".to_string()]));
        }
        println!(
            "Published ShipmentDispatched event: id={}, tracking={}, message_id={}",
            payload.id, payload.tracking_number, message_id
        );
        BezResult::success(None)
    }
}

impl Default for ShipmentDispatchedProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl IOutboxProcessor for ShipmentDispatchedProcessor {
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
    fn test_shipment_processor_can_process() {
        let processor = ShipmentDispatchedProcessor::new();
        let shipment = ShipmentDispatched {
            id: 1,
            tracking_number: "TRK123".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&shipment);

        assert!(processor.can_process(&message));
    }

    #[test]
    fn test_shipment_processor_process() {
        let processor = ShipmentDispatchedProcessor::new();
        let shipment = ShipmentDispatched {
            id: 1,
            tracking_number: "TRK123".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&shipment);

        let result = processor.process_async(&message);
        assert!(result.is_success());
    }
}
