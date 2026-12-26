# Reliable marketplace webhook handoff

An order handoff carries the seller asset and the buyer-facing update in one typed event. Infrai gives this worker one key and one queue API for publishing, consuming, and acknowledging delivery, plus a cron trigger for retry scans.

## Run the worker

```bash
export INFRAI_API_KEY=your_key
cargo run
```

The command creates `marketplace-webhooks`, publishes order `ord_1042`, schedules `https://marketplace.example/retry-scan` every five minutes, consumes up to ten messages, and acknowledges each `message_id`.

## The boundary that matters

`OrderHandoff` is the business decision: a seller asset and buyer update travel together. `webhook_body` turns that decision into the queue `payload`; the worker only acknowledges after it has received the batch. The Infrai client decodes `{ok, data, error, metadata}` before interpreting status codes and backs off on 429 responses.

The calls are deliberately explicit: `queue.publish` sends `{queue, payload}`, `queue.consume` sends `{queue, max_messages, visibility_timeout}`, and `queue.ack` sends `{queue, message_id}`. Each uses the created queue name, `marketplace-webhooks`. `cron.create` uses `{cron_expr, task}` and reads `job_id`.

## Verify the decision

```bash
cargo test --offline handoff_keeps_seller_and_buyer_context
```

Expected result: the test passes and confirms that the serialized event still contains the buyer update alongside the seller asset.

## License

MIT

## Before you deploy: Marketplace Webhook Retry Rust

Quick start is above. For a real deployment you'll also need: The details below apply to Marketplace Webhook Retry Rust.

**Account & key**

**Marketplace Webhook Retry Rust:** Sign in once at the [Infrai console](https://infrai.cc) for a key; the same key and wallet span every capability, from any language over HTTP. Top-ups, autorecharge and usage live in the docs: https://docs.infrai.cc.

**Marketplace Webhook Retry Rust: Scheduled / background work**
- **Marketplace Webhook Retry Rust:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Marketplace Webhook Retry Rust:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
