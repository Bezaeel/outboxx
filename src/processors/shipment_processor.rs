use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

use crate::core::BezResult;
use crate::domain::outbox_message_entity::OutboxMessageEntity;
use crate::processors::base_outbox_processor::DynOutboxProcessor;

/// Shipment model - the payload type this processor handles
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShipmentDispatched {
    pub id: i32,
    pub tracking_number: String,
}

/// Shipment processor - lean implementation like C# SalesAgentActivatedProcessor
pub struct ShipmentDispatchedProcessor {
    payload_type_name: String,
}

impl ShipmentDispatchedProcessor {
    pub fn new() -> Self {
        Self {
            payload_type_name: std::any::type_name::<ShipmentDispatched>().to_string(),
        }
    }
}

impl Default for ShipmentDispatchedProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl DynOutboxProcessor for ShipmentDispatchedProcessor {
    fn can_process(&self, message: &OutboxMessageEntity) -> bool {
        message.payload_type == self.payload_type_name
    }

    fn process(&self, message: &OutboxMessageEntity) -> BezResult<()> {
        let payload: ShipmentDispatched = match message.deserialize_payload() {
            Ok(p) => p,
            Err(e) => return BezResult::invalid_with_message(
                format!("Unable to deserialize ShipmentDispatched: {}", e),
                None,
            ),
        };

        let base_properties = message.base_telemetry_properties();
        self.process_internal(message.id, payload, base_properties)
    }
}

impl ShipmentDispatchedProcessor {
    /// The actual processing logic
    fn process_internal(
        &self,
        message_id: Uuid,
        payload: ShipmentDispatched,
        _telemetry_properties: HashMap<String, String>,
    ) -> BezResult<()> {
        println!(
            "Published ShipmentDispatched event: id={}, tracking={}, message_id={}",
            payload.id, payload.tracking_number, message_id
        );

        BezResult::success(None)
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

        let result = processor.process(&message);
        assert!(result.is_success());
    }
}
