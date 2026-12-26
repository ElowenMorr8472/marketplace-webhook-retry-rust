use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::env;
use std::time::Duration;
use thiserror::Error;

const BASE: &str = "https://api.infrai.cc";

#[derive(Debug, Error)]
enum AppError {
    #[error("missing INFRAI_API_KEY")]
    MissingKey,
    #[error("transport: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("infrai {code}: {message}")]
    Infrai { code: String, message: String },
    #[error("invalid response")]
    Decode,
}

#[derive(Debug, Deserialize)]
struct Envelope {
    ok: bool,
    data: Option<Value>,
    error: Option<Value>,
}

#[derive(Clone)]
struct Infrai {
    http: Client,
    key: String,
}

impl Infrai {
    fn new() -> Result<Self, AppError> {
        Ok(Self { http: Client::new(), key: env::var("INFRAI_API_KEY").map_err(|_| AppError::MissingKey)? })
    }

    async fn post(&self, path: &str, body: Value) -> Result<Value, AppError> {
        let mut delay = Duration::from_millis(250);
        for attempt in 0..4 {
            let response = self.http.post(format!("{BASE}{path}")).bearer_auth(&self.key)
                .header("Content-Type", "application/json").json(&body).send().await?;
            let retry_after = response.headers().get("retry-after").and_then(|v| v.to_str().ok()).and_then(|v| v.parse::<u64>().ok());
            let status = response.status();
            let env: Envelope = response.json().await.map_err(|_| AppError::Decode)?;
            if !env.ok {
                let err = env.error.unwrap_or_else(|| json!({}));
                let code = err.get("code").and_then(Value::as_str).unwrap_or("REQUEST_REJECTED").to_owned();
                let message = err.get("message").and_then(Value::as_str).unwrap_or("request rejected").to_owned();
                if status == StatusCode::TOO_MANY_REQUESTS && attempt < 3 {
                    tokio::time::sleep(Duration::from_secs(retry_after.unwrap_or(delay.as_secs().max(1)))).await;
                    delay *= 2;
                    continue;
                }
                return Err(AppError::Infrai { code, message });
            }
            return env.data.ok_or(AppError::Decode);
        }
        Err(AppError::Decode)
    }

    async fn queue_create(&self, name: &str) -> Result<Value, AppError> { self.post("/v1/queue/create", json!({"name": name})).await }
    async fn queue_publish(&self, queue: &str, payload: Value) -> Result<Value, AppError> { self.post("/v1/queue/publish", json!({"queue": queue, "payload": payload})).await }
    async fn queue_consume(&self, queue: &str, max_messages: u64, visibility_timeout: u64) -> Result<Value, AppError> { self.post("/v1/queue/consume", json!({"queue": queue, "max_messages": max_messages, "visibility_timeout": visibility_timeout})).await }
    async fn queue_ack(&self, queue: &str, message_id: &str) -> Result<Value, AppError> { self.post("/v1/queue/ack", json!({"queue": queue, "message_id": message_id})).await }
    async fn cron_create(&self, task: &str) -> Result<Value, AppError> { self.post("/v1/cron/create", json!({"cron_expr": "*/5 * * * *", "task": task})).await }
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct OrderHandoff { order_id: String, seller_asset: String, buyer_update: String }

fn webhook_body(order: OrderHandoff) -> Value { json!({"event": "order.handoff", "order": order}) }

#[tokio::main]
async fn main() -> Result<(), AppError> {
    let api = Infrai::new()?;
    let queue = "marketplace-webhooks";
    api.queue_create(queue).await?;
    let order = OrderHandoff { order_id: "ord_1042".into(), seller_asset: "asset_77".into(), buyer_update: "shipped".into() };
    // queue.publish is the handoff from the order decision to delivery.
    api.queue_publish(queue, webhook_body(order)).await?;
    let cron = api.cron_create("https://marketplace.example/retry-scan").await?;
    let messages = api.queue_consume(queue, 10, 60).await?;
    if let Some(items) = messages.get("items").and_then(Value::as_array) {
        for item in items { if let Some(id) = item.get("message_id").and_then(Value::as_str) { api.queue_ack(queue, id).await?; } }
    }
    println!("queued webhook batch; retry scan job {}", cron.get("job_id").and_then(Value::as_str).unwrap_or("created"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handoff_keeps_seller_and_buyer_context() {
        let order = OrderHandoff { order_id: "o1".into(), seller_asset: "a1".into(), buyer_update: "packed".into() };
        let body = webhook_body(order);
        assert_eq!(body["event"], "order.handoff");
        assert_eq!(body["order"]["buyer_update"], "packed");
    }
}
