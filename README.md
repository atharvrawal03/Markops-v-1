# Markops-v-1
This is the base for my leagcy project. 

Architecture & Engineering
Sub-100ms end-to-end latency pipeline
full streaming data pipeline — Redpanda → Stream Processor → Redis → WebSocket → Browser — that delivers real market ticks to the UI in under 100ms. 

Dual read-path with automatic failover

The Quote API silently falls back from Redis to TimescaleDB if Redis goes down, and automatically recovers back to Redis without any restart.


Circuit breaker on the Finnhub feed
If the live data source fails 6 times, the system automatically switches to mock data and retries Finnhub after 120 seconds. Zero downtime on data source failure.

Real-Time UI
Per-symbol flash animations with independent timers

Each ticker card flashes green/red on price change with its own isolated timer — so 10 symbols updating simultaneously never interfere with each other's animations.

Live sparkline charts at 5Hz with zero jank

Recharts sparklines update 5 times per second per symbol with no animation lag — achieved by disabling re-animation on live feeds


 browser reconnects automatically after any disconnect — 1s, 2s, 4s, 8s up to 30s — with no duplicate connections, using a ref-based guard instead of stale state.
