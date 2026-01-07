use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

use outboxx::{
    IOutboxProcessor, InMemoryOutboxRepository, OrderCreated, OrderCreatedProcessor,
    OutboxMessageEntity, OutboxRepository, OutboxWorkerConfig, OutboxWorkerService,
    ShipmentDispatched, ShipmentDispatchedProcessor,
};

#[tokio::main]
async fn main() {
    println!("Outbox Processor - Worker Service");
    println!("==================================\n");

    // Create repository (wrap in Arc for shared ownership)
    let repository = Arc::new(InMemoryOutboxRepository::new());

    // Seed some test messages
    seed_test_messages(&repository);

    // Register processors
    let processors: Vec<Box<dyn IOutboxProcessor>> = vec![
        Box::new(OrderCreatedProcessor::new()),
        Box::new(ShipmentDispatchedProcessor::new()),
    ];

    // Configure the worker
    let config = OutboxWorkerConfig::new(
        10,                            // batch_size
        Duration::from_millis(500),    // poll_interval when messages found
        Duration::from_secs(2),        // idle_interval when no messages
    );

    // Create shutdown channel
    let (shutdown_tx, shutdown_rx) = watch::channel(false);


    // Create and start the worker service
    let worker = OutboxWorkerService::new(processors, repository, config);

    // Handle Ctrl+C for graceful shutdown
    let shutdown_tx_clone = shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
        println!("\nCtrl+C received, initiating shutdown...");
        let _ = shutdown_tx_clone.send(true);
    });

    // Run the worker (blocks until shutdown)
    worker.run(shutdown_rx).await;

    // Cleanup
    println!("Application terminated.");
}

/// Seeds the repository with initial test messages
fn seed_test_messages(repository: &impl OutboxRepository) {
    println!("Seeding initial test messages...\n");
    
    for i in 0..6 {
        if i % 2 == 0 {
            let model = OrderCreated {
                id: i,
                name: format!("Order-{}", i),
                email: format!("customer{}@example.com", i),
            };
            repository.enqueue_message(OutboxMessageEntity::enqueue(&model));
        } else {
            let model = ShipmentDispatched {
                id: i,
                tracking_number: format!("TRK-{:06}", i * 1000),
            };
            repository.enqueue_message(OutboxMessageEntity::enqueue(&model));
        }
    }

    // poisoned message
    let poisoned_message = OrderCreated {
        id: 7,
        name: "Order-7".to_string(),
        email: "".to_string(),
    };

    let failed_message = ShipmentDispatched {
        id: 8,
        tracking_number: "".to_string(),
    };
    
    repository.enqueue_many(vec![
        OutboxMessageEntity::enqueue(&poisoned_message),
        OutboxMessageEntity::enqueue(&failed_message),
    ]);


    
    println!("Seeded 8 initial messages\n");
}
