use std::marker::PhantomData;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::core::BezResult;
use crate::domain::outbox_message_entity::OutboxMessageEntity;

pub trait IOutboxProcessor: Send + Sync {
    fn can_process(&self, message: &OutboxMessageEntity) -> bool;
    fn process_async(&self, message: &OutboxMessageEntity) -> BezResult<()>;
}

pub struct BaseOutboxProcessor<T> {
    _marker: PhantomData<T>,
}

impl<T> BaseOutboxProcessor<T> {
    pub fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> Default for BaseOutboxProcessor<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> BaseOutboxProcessor<T> {
    pub fn can_process(&self, message: &OutboxMessageEntity) -> bool {
        let type_name = std::any::type_name::<T>();
        message.payload_type == type_name
    }

    pub fn process_async<F>(
        &self,
        message: &OutboxMessageEntity,
        process_func: F,
    ) -> BezResult<()>
    where
        T: DeserializeOwned,
        F: FnOnce(Uuid, T) -> BezResult<()>,
    {
        println!("started processing {} message.", message.payload_type);
        let payload: T = match serde_json::from_str(&message.payload) {
            Ok(p) => p,
            Err(e) => {
                println!("unable to deserialize...");
                return BezResult::invalid_with_message(
                    format!("Unable to deserialize: {}", e),
                    None,
                );
            }
        };

        let result = process_func(message.id, payload);

        println!("completed processing {} message.", message.payload_type);
        result
    }
}
