import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime
from typing import Any, Dict, List

import asyncpg
from aiokafka import AIOKafkaConsumer
from redis.asyncio import Redis
from aiohttp import web

REDPANDA_BROKERS       = os.getenv("REDPANDA_BROKERS", "redpanda:9092")
REDIS_URL              = os.getenv("REDIS_URL",        "redis://redis:6379")
TIMESCALEDB_URL        = os.getenv("TIMESCALEDB_URL",  "postgresql://postgres:postgres@timescaledb:5432/markops")
CONSUMER_GROUP         = os.getenv("CONSUMER_GROUP",   "stream-processor-v1")
LOG_LEVEL              = os.getenv("LOG_LEVEL",        "INFO")
TOPIC                  = "market.ticks"
HEALTH_PORT            = 8082
DB_FLUSH_INTERVAL_SEC  = 1.0
# FIX BUG 4: 10 instead of 100 — limits reprocessing on crash to ≤9 ticks
COMMIT_EVERY           = int(os.getenv("COMMIT_EVERY",        "10"))
# FIX BUG 3: cap re-queue buffer so sustained DB outage can't OOM the process
MAX_REQUEUE_SIZE       = int(os.getenv("MAX_REQUEUE_SIZE",   "5000"))

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("stream-processor")


async def health_handler(request: web.Request) -> web.Response:
    return web.json_response({"status": "healthy", "service": "stream-processor", "timestamp": time.time()})

async def start_health_server():
    app = web.Application()
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", HEALTH_PORT)
    await site.start()
    logger.info(f"Health server on :{HEALTH_PORT}")
    return runner


async def init_db_schema(pool: asyncpg.Pool):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS ticks (
                time       TIMESTAMPTZ      NOT NULL,
                symbol     TEXT             NOT NULL,
                price      DOUBLE PRECISION NOT NULL,
                volume     BIGINT           NOT NULL,
                prev_price DOUBLE PRECISION DEFAULT NULL
            );
        """)
        try:
            await conn.execute(
                "SELECT create_hypertable('ticks', 'time', if_not_exists => TRUE);"
            )
            logger.info("TimescaleDB hypertable ready")
        except Exception as e:
            logger.warning(f"Hypertable note: {e}")
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time
            ON ticks (symbol, time DESC);
        """)


class StreamProcessor:
    def __init__(self):
        self.consumer:    AIOKafkaConsumer      = None
        self.redis:       Redis                 = None
        self.db_pool:     asyncpg.Pool          = None
        self.shutdown_event                     = asyncio.Event()
        self.db_buffer:   List[Dict[str, Any]]  = []
        self.buffer_lock                        = asyncio.Lock()
        self.messages_processed                 = 0
        self.db_inserts                         = 0

    async def start(self):
        self.redis = Redis.from_url(
            REDIS_URL, decode_responses=True,
            socket_connect_timeout=5, socket_keepalive=True,
        )
        await self.redis.ping()
        logger.info("Redis connected")

        self.db_pool = await asyncpg.create_pool(
            TIMESCALEDB_URL, min_size=2, max_size=10, command_timeout=10,
        )
        logger.info("TimescaleDB pool created")
        await init_db_schema(self.db_pool)

        flusher_task = asyncio.create_task(self._db_flusher())

        self.consumer = AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=REDPANDA_BROKERS,
            group_id=CONSUMER_GROUP,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=False,
            max_poll_records=500,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
        )
        await self.consumer.start()
        logger.info(f"Kafka consumer started on topic `{TOPIC}`")

        try:
            async for msg in self.consumer:
                if self.shutdown_event.is_set():
                    break
                await self._process_message(msg)
                self.messages_processed += 1
                # FIX BUG 4: commit every COMMIT_EVERY messages (default 10)
                if self.messages_processed % COMMIT_EVERY == 0:
                    await self.consumer.commit()
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            await self.consumer.commit()
            await self.consumer.stop()
            flusher_task.cancel()
            try:
                await flusher_task
            except asyncio.CancelledError:
                pass
            await self._flush_db_buffer()
            await self.db_pool.close()
            await self.redis.close()
            logger.info("Stream processor stopped cleanly")

    async def _process_message(self, msg):
        tick       = msg.value
        symbol     = tick["symbol"]
        price      = tick["price"]
        prev_price = tick.get("prev_price", price)
        volume     = tick.get("volume", 0)
        timestamp  = tick.get("timestamp", time.time())
        change         = price - prev_price
        change_percent = (change / prev_price * 100) if prev_price else 0.0

        await self.redis.hset(
            f"ticker:{symbol}",
            mapping={
                "price":         str(price),
                "prev_price":    str(prev_price),
                "change":        str(round(change, 4)),
                "changePercent": str(round(change_percent, 4)),
                "volume":        str(volume),
                "timestamp":     str(timestamp),
            },
        )
        enriched_tick = {
            "symbol":        symbol,
            "price":         price,
            "change":        round(change, 4),
            "changePercent": round(change_percent, 4),
            "volume":        volume,
            "timestamp":     timestamp,
        }
        await self.redis.publish("ticker:updates", json.dumps(enriched_tick))

        async with self.buffer_lock:
            self.db_buffer.append({
                "time":       datetime.fromtimestamp(timestamp),
                "symbol":     symbol,
                "price":      price,
                "volume":     volume,
                "prev_price": prev_price,
            })

    async def _db_flusher(self):
        while not self.shutdown_event.is_set():
            try:
                await asyncio.wait_for(
                    self.shutdown_event.wait(), timeout=DB_FLUSH_INTERVAL_SEC
                )
            except asyncio.TimeoutError:
                pass
            await self._flush_db_buffer()

    async def _flush_db_buffer(self):
        async with self.buffer_lock:
            if not self.db_buffer:
                return
            batch          = self.db_buffer[:]
            self.db_buffer = []
        try:
            async with self.db_pool.acquire() as conn:
                await conn.copy_records_to_table(
                    "ticks",
                    records=[
                        (r["time"], r["symbol"], r["price"], r["volume"], r["prev_price"])
                        for r in batch
                    ],
                    columns=["time", "symbol", "price", "volume", "prev_price"],
                )
            self.db_inserts += len(batch)
            if self.db_inserts % 1000 == 0:
                logger.info(f"TimescaleDB inserts: {self.db_inserts}")
        except Exception as e:
            logger.error(f"TimescaleDB insert failed: {e}")
            # FIX BUG 3: cap re-queue to MAX_REQUEUE_SIZE to prevent OOM
            async with self.buffer_lock:
                available = MAX_REQUEUE_SIZE - len(self.db_buffer)
                if available > 0:
                    self.db_buffer.extend(batch[:available])
                    dropped = max(0, len(batch) - available)
                else:
                    dropped = len(batch)
                if dropped:
                    logger.warning(
                        f"DB buffer full ({MAX_REQUEUE_SIZE} cap). "
                        f"Dropped {dropped} records to prevent OOM."
                    )


async def main():
    shutdown_event = asyncio.Event()
    processor      = StreamProcessor()
    processor.shutdown_event = shutdown_event

    def signal_handler(sig):
        logger.info(f"Received signal {sig.name}, shutting down...")
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda s=sig: signal_handler(s))

    health_runner = await start_health_server()
    try:
        await processor.start()
    finally:
        await health_runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
