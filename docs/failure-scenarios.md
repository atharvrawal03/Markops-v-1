# Failure Scenarios & System Behavior

## 1. Redis Down
Quote API falls back to TimescaleDB automatically. Latency increases from ~2ms to ~40ms.
Recovery is automatic — a background task probes Redis every 5s and restores the fast
path without needing a restart.

## 2. Finnhub Rate Limit
Circuit breaker opens after 5 failures in 60 seconds. Mock data generator takes over
seamlessly. Retries Finnhub after 120 seconds.

## 3. Stream Processor Crash
Docker restart policy respawns container. Resumes from last committed Kafka offset.
Commit interval is 10 messages so at most 9 duplicates on crash. Downtime <5 seconds.

## 4. WebSocket Disconnect
Client detects disconnect within 5 seconds. Auto-reconnects with exponential backoff
(1s, 2s, 4s, 8s, 16s, max 30s). Per-symbol flash timers prevent visual cross-symbol
interference during rapid reconnect.

## 5. TimescaleDB Backpressure
DB write buffer capped at 5000 records. Excess dropped with warning log to prevent OOM
during sustained outage.

## 6. Quote API Overload
FastAPI async backpressure. Returns HTTP 503 with Retry-After header if Redis pool
exhausted.
