use std::collections::HashMap;
use std::time::Duration;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::Message;
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

#[derive(Debug, Deserialize)]
struct Trade {
    token: String,
    price: f64,
    timestamp: String,
}

#[derive(Debug, Serialize)]
struct RsiResult {
    token: String,
    rsi: f64,
    timestamp: String,
}

fn calculate_rsi(prices: &[f64]) -> Option<f64> {
    if prices.len() < 15 {
        return None;
    }

    let mut gains = 0.0;
    let mut losses = 0.0;

    for i in 1..15 {
        let diff = prices[i] - prices[i - 1];
        if diff > 0.0 {
            gains += diff;
        } else {
            losses -= diff;
        }
    }

    if losses == 0.0 {
        return Some(100.0);
    }

    let rs = gains / losses;
    Some(100.0 - (100.0 / (1.0 + rs)))
}

async fn process_message(msg: &BorrowedMessage<'_>, history: &mut HashMap<String, Vec<f64>>, producer: &FutureProducer) {
    if let Some(payload) = msg.payload_view::<str>().ok().flatten() {
        if let Ok(trade) = serde_json::from_str::<Trade>(payload) {
            let prices = history.entry(trade.token.clone()).or_default();
            prices.push(trade.price);
            if prices.len() > 15 {
                prices.remove(0);
            }

            if let Some(rsi) = calculate_rsi(prices) {
                let result = RsiResult {
                    token: trade.token,
                    rsi,
                    timestamp: trade.timestamp,
                };

                let json = serde_json::to_string(&result).unwrap();
                let _ = producer.send(
                    FutureRecord::to("rsi-data").payload(&json).key(&result.token),
                    Duration::from_secs(0),
                ).await;
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("group.id", "rsi-group")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&["trade-data"]).expect("Subscription failed");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .create()
        .expect("Producer creation failed");

    let mut history: HashMap<String, Vec<f64>> = HashMap::new();

    loop {
        match consumer.recv().await {
            Ok(msg) => process_message(&msg, &mut history, &producer).await,
            Err(e) => {
                eprintln!("Kafka error: {}", e);
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
