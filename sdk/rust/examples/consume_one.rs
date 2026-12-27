use std::io::Write;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use siroq_client::{SiroqClient, SiroqConfig};
use tokio::sync::Notify;

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("consume_one error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = env_or("SIROQ_GRPC_ADDR", "127.0.0.1:9443");
    let api_key = std::env::var("SIROQ_API_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let source = env_or("SIROQ_SOURCE", "rust-consumer");
    let destination = env_or("SIROQ_DEST", "orders.ingest");
    let consumer_group = env_or("SIROQ_GROUP", "rust-e2e-group");

    let client = SiroqClient::connect(SiroqConfig {
        endpoint,
        source,
        api_key,
        nack_delay_ms: 200,
    })
    .await?;

    let done = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(Notify::new());

    let done_cb = Arc::clone(&done);
    let shutdown_cb = Arc::clone(&shutdown);

    client
        .subscribe_with_shutdown(
            destination,
            consumer_group,
            1,
            shutdown.notified(),
            move |msg| {
                let done_cb = Arc::clone(&done_cb);
                let shutdown_cb = Arc::clone(&shutdown_cb);
                async move {
                    if !done_cb.swap(true, Ordering::SeqCst) {
                        let body_val = serde_json::from_slice::<serde_json::Value>(&msg.body)
                            .unwrap_or_else(|_| {
                                serde_json::Value::String(
                                    String::from_utf8_lossy(&msg.body).into_owned(),
                                )
                            });

                        let line = serde_json::json!({
                            "message_id": msg.message_id,
                            "correlation_id": msg.correlation_id,
                            "traceparent": msg.traceparent,
                            "source": msg.source,
                            "type": msg.event_type,
                            "destination": msg.destination,
                            "headers": msg.headers,
                            "body": body_val,
                        });

                        println!("{line}");
                        let _ = std::io::stdout().flush();
                        shutdown_cb.notify_one();
                    }
                    Ok(())
                }
            },
        )
        .await?;

    Ok(())
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}
