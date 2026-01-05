use outboxx::{
    InMemoryOutboxRepository, OrderCreated, OrderCreatedProcessor, OutboxMessageEntity,
    DynOutboxProcessor, OutboxRepository, ProcessTopQueuedMessagesCommandHandler,
    ShipmentDispatched, ShipmentDispatchedProcessor,
};

fn main() {
    println!("Outbox Processor - Rust Implementation");
    println!("(Similar to C# Outbox pattern)");
    println!("=======================================\n");

    // Create repository (like C# IOutboxRepository)
    let repository = InMemoryOutboxRepository::new();

    // Enqueue some test messages (simulating domain events)
    enqueue_test_messages(&repository);

    // Register processors (like C# DependencyInjection.AddOutbox())
    let processors: Vec<Box<dyn DynOutboxProcessor>> = vec![
        Box::new(OrderCreatedProcessor::new()),
        Box::new(ShipmentDispatchedProcessor::new()),
    ];

    // Create command handler (like C# ProcessTopQueuedMessagesCommandHandler)
    let handler = ProcessTopQueuedMessagesCommandHandler::new(processors, &repository);

    println!("Processing queued messages...\n");

    // Process messages (like C# ProcessTopQueuedMessagesAsync)
    let result = handler.process_top_queued_messages(10);

    println!("\n=======================================");
    println!("Processing complete!");
    println!("Total processed: {}", result.processed_messages_count);
}

/// Simulates enqueuing domain events to the outbox
fn enqueue_test_messages(repository: &impl OutboxRepository) {
    for i in 0..6 {
        if i % 2 == 0 {
            let event = OrderCreated {
                id: i,
                name: format!("Order-{}", i),
                email: format!("customer{}@example.com", i),
            };
            repository.enqueue_message(OutboxMessageEntity::enqueue(&event));
        } else {
            let event = ShipmentDispatched {
                id: i,
                tracking_number: format!("TRK-{:06}", i * 1000),
            };
            repository.enqueue_message(OutboxMessageEntity::enqueue(&event));
        }
    }
    println!("Enqueued 6 test messages to outbox\n");
}
