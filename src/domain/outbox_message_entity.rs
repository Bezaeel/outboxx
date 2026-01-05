use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

pub const MAX_RETRIES: i32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum OutboxMessageStatus {
    Queued,
    Poisoned,
    Completed,
    Exceeded,
}

impl std::fmt::Display for OutboxMessageStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OutboxMessageStatus::Queued => write!(f, "QUEUED"),
            OutboxMessageStatus::Poisoned => write!(f, "POISONED"),
            OutboxMessageStatus::Completed => write!(f, "COMPLETED"),
            OutboxMessageStatus::Exceeded => write!(f, "EXCEEDED"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxMessageEntity {
    pub id: Uuid,
    pub payload: String,
    pub payload_type: String,
    pub attempts: i32,
    pub status: OutboxMessageStatus,
    pub is_synthetic: bool,
    pub enqueued_at_utc: DateTime<Utc>,
    pub updated_at_utc: DateTime<Utc>,
    pub completed_at_utc: Option<DateTime<Utc>>,
}

impl OutboxMessageEntity {
    /// Creates a new outbox message by serializing the payload
    pub fn enqueue<T: Serialize>(payload: &T) -> Self {
        let serialized = serde_json::to_string(payload).unwrap_or_default();
        let payload_type = std::any::type_name::<T>().to_string();

        Self {
            id: Uuid::new_v4(),
            payload: serialized,
            payload_type,
            attempts: 1,
            status: OutboxMessageStatus::Queued,
            is_synthetic: false,
            enqueued_at_utc: Utc::now(),
            updated_at_utc: Utc::now(),
            completed_at_utc: None,
        }
    }

    /// Marks the message as completed
    pub fn complete(&mut self) {
        self.status = OutboxMessageStatus::Completed;
        self.completed_at_utc = Some(Utc::now());
        self.updated_at_utc = Utc::now();
    }

    /// Marks the message as poisoned (unprocessable)
    pub fn poison(&mut self) {
        self.status = OutboxMessageStatus::Poisoned;
        self.updated_at_utc = Utc::now();
    }

    /// Either requeues the message or marks it as exceeded based on retry count
    pub fn fail_or_requeue(&mut self) {
        self.updated_at_utc = Utc::now();
        if self.attempts >= MAX_RETRIES {
            self.status = OutboxMessageStatus::Exceeded;
        } else {
            self.status = OutboxMessageStatus::Queued;
            self.attempts += 1;
        }
    }

    /// Deserializes the payload into the specified type
    pub fn deserialize_payload<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.payload)
    }

    /// Returns base telemetry properties for this message (like C# version)
    pub fn base_telemetry_properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::new();
        props.insert("OutboxId".to_string(), self.id.to_string());
        props.insert("OutboxPayloadType".to_string(), self.payload_type.clone());
        props.insert("OutboxAttempts".to_string(), self.attempts.to_string());
        props.insert("OutboxStatus".to_string(), self.status.to_string());
        props.insert(
            "OutboxEnqueuedAtUtc".to_string(),
            self.enqueued_at_utc.format("%Y-%m-%dT%H:%M:%S").to_string(),
        );
        props.insert(
            "OutboxUpdatedAtUtc".to_string(),
            self.updated_at_utc.format("%Y-%m-%dT%H:%M:%S").to_string(),
        );
        props.insert("OutboxIsSynthetic".to_string(), self.is_synthetic.to_string());
        props
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct TestPayload {
        id: i32,
        name: String,
    }

    #[test]
    fn test_enqueue_creates_message() {
        let payload = TestPayload {
            id: 1,
            name: "test".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&payload);

        assert_eq!(message.status, OutboxMessageStatus::Queued);
        assert_eq!(message.attempts, 1);
        assert!(message.payload_type.contains("TestPayload"));
    }

    #[test]
    fn test_base_telemetry_properties() {
        let payload = TestPayload {
            id: 1,
            name: "test".to_string(),
        };
        let message = OutboxMessageEntity::enqueue(&payload);
        let props = message.base_telemetry_properties();

        assert!(props.contains_key("OutboxId"));
        assert!(props.contains_key("OutboxPayloadType"));
        assert!(props.contains_key("OutboxAttempts"));
        assert!(props.contains_key("OutboxStatus"));
    }
}
