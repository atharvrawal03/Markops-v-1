# Design Decisions

## Redpanda over Kafka
No Zookeeper dependency. Single binary. C++ implementation = 10x lower p99 latency.
100% Kafka API compatible.

## Redis as Primary Read Store
Sub-millisecond reads. Built-in Pub/Sub. Hash per ticker is perfect for latest-price
lookups. Fallback to TimescaleDB if Redis fails. Auto-recovery without restart.

## Separate WebSocket Gateway (Node.js)
Node.js event loop handles 10k+ concurrent WebSocket connections. Python asyncio
struggles beyond 1,000. Decouples push layer from REST API. Redis subscribe() is
re-issued on every reconnect so a Redis blip never silently kills the broadcast.

## Python for Data Pipeline
Rich ecosystem (aiokafka, asyncpg). AsyncIO mature for I/O-bound workloads.
GIL not a problem for network-bound code.

## FastAPI for Quote API
ASGI + uvicorn = 10k+ req/sec. Pydantic type safety. Prometheus instrumentation
out of the box. Auto-generated Swagger at /docs. Uses Redis SCAN (not KEYS) so
large key spaces don't block the event loop.

## TimescaleDB for Historical
Postgres compatible. Hypertables for time-series. Serves as compliance store and
Quote API fallback. Not on hot path.

## Next.js + Recharts
SSR shell + client-side streaming. Declarative charts. Tailwind for rapid dark-mode
UI. NEXT_PUBLIC_* vars baked at build time via Docker ARG.
