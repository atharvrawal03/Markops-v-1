import asyncio
import json
import logging
import os
import signal
import time
from typing import Dict, Optional

import websockets
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError
from aiohttp import web

from mock_generator import MockDataGenerator

REDPANDA_BROKERS      = os.getenv("REDPANDA_BROKERS",      "redpanda:9092")
FINNHUB_API_KEY       = os.getenv("FINNHUB_API_KEY",       "").strip()
MOCK_TICK_INTERVAL_MS = int(os.getenv("MOCK_TICK_INTERVAL_MS", "200"))
LOG_LEVEL             = os.getenv("LOG_LEVEL",             "INFO")
TOPIC                 = "market.ticks"
HEALTH_PORT           = 8081
CB_FAILURE_THRESHOLD  = 5
CB_RESET_TIMEOUT_SEC  = 120

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion")


class CircuitBreaker:
    CLOSED    = "closed"
    OPEN      = "open"
    HALF_OPEN = "half_open"

    def __init__(self, failure_threshold: int, reset_timeout: int):
        self.failure_threshold = failure_threshold
        self.reset_timeout     = reset_timeout
        self.state             = self.CLOSED
        self.failures          = 0
        self.last_failure_time: Optional[float] = None

    def record_success(self):
        self.failures = 0
        self.state    = self.CLOSED

    def record_failure(self):
        self.failures         += 1
        self.last_failure_time = time.time()
        if self.failures >= self.failure_threshold:
            self.state = self.OPEN
            logger.warning("Circuit breaker OPEN")

    def can_attempt(self) -> bool:
        if self.state == self.CLOSED:
            return True
        if self.state == self.OPEN:
            if self.last_failure_time and (
                time.time() - self.last_failure_time > self.reset_timeout
            ):
                self.state = self.HALF_OPEN
                logger.info("Circuit breaker HALF_OPEN")
                return True
            return False
        return True


# FIX BUG 1: track the true previous price per symbol so Finnhub
# ticks carry a real prev_price instead of prev_price == price,
# which made change/changePercent always 0 in the stream-processor.
class PriceTracker:
    def __init__(self):
        self._prices: Dict[str, float] = {}

    def update(self, symbol: str, price: float) -> float:
        prev = self._prices.get(symbol, price)
        self._prices[symbol] = price
        return prev

price_tracker = PriceTracker()


async def health_handler(request: web.Request) -> web.Response:
    return web.json_response({"status": "healthy", "service": "ingestion"})

async def start_health_server():
    app = web.Application()
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", HEALTH_PORT)
    await site.start()
    logger.info(f"Health server on :{HEALTH_PORT}")
    return runner


# FIX BUG 2: create the topic before starting the producer so the
# service works on clusters where auto.create.topics.enable=false.
async def ensure_topic(brokers: str, topic: str, retries: int = 10):
    for attempt in range(1, retries + 1):
        try:
            admin = AIOKafkaAdminClient(bootstrap_servers=brokers)
            await admin.start()
            try:
                await admin.create_topics([
                    NewTopic(name=topic, num_partitions=4, replication_factor=1)
                ])
                logger.info(f"Topic '{topic}' created")
            except TopicAlreadyExistsError:
                logger.info(f"Topic '{topic}' already exists")
            finally:
                await admin.close()
            return
        except Exception as e:
            logger.warning(f"Topic creation attempt {attempt}/{retries} failed: {e}")
            await asyncio.sleep(3)
    raise RuntimeError(f"Could not ensure topic '{topic}' after {retries} attempts")


async def finnhub_producer(
    producer: AIOKafkaProducer,
    cb: CircuitBreaker,
    symbols: list,
    shutdown_event: asyncio.Event,
):
    if not FINNHUB_API_KEY:
        logger.info("No FINNHUB_API_KEY — skipping Finnhub source")
        return
    uri = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"
    while not shutdown_event.is_set():
        if not cb.can_attempt():
            await asyncio.sleep(5)
            continue
        try:
            logger.info("Connecting to Finnhub...")
            async with websockets.connect(uri, ping_interval=20, ping_timeout=10) as ws:
                cb.record_success()
                for sym in symbols:
                    await ws.send(json.dumps({"type": "subscribe", "symbol": sym}))
                async for message in ws:
                    if shutdown_event.is_set():
                        break
                    data = json.loads(message)
                    if data.get("type") != "trade":
                        continue
                    for trade in data.get("data", []):
                        sym   = trade["s"]
                        price = float(trade["p"])
                        # FIX BUG 1: use PriceTracker for a real prev_price
                        prev_price = price_tracker.update(sym, price)
                        tick = {
                            "symbol":     sym,
                            "price":      price,
                            "prev_price": prev_price,
                            "volume":     int(trade.get("v", 0)),
                            "timestamp":  trade["t"] / 1000.0,
                        }
                        await producer.send(TOPIC, tick)
        except Exception as e:
            logger.error(f"Finnhub error: {e}")
            cb.record_failure()
            await asyncio.sleep(5)


async def mock_producer(
    producer: AIOKafkaProducer,
    generator: MockDataGenerator,
    shutdown_event: asyncio.Event,
):
    logger.info(f"Mock producer started — interval {MOCK_TICK_INTERVAL_MS}ms")
    interval_sec = MOCK_TICK_INTERVAL_MS / 1000.0
    while not shutdown_event.is_set():
        start  = time.time()
        ticks  = generator.generate_batch()
        for tick in ticks:
            await producer.send(TOPIC, tick)
        elapsed    = time.time() - start
        sleep_time = max(0, interval_sec - elapsed)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=sleep_time)
        except asyncio.TimeoutError:
            pass


async def mock_fallback_watcher(
    producer: AIOKafkaProducer,
    generator: MockDataGenerator,
    cb: CircuitBreaker,
    shutdown_event: asyncio.Event,
):
    while not shutdown_event.is_set():
        if cb.state == CircuitBreaker.OPEN:
            ticks = generator.generate_batch()
            for tick in ticks:
                await producer.send(TOPIC, tick)
            await asyncio.sleep(MOCK_TICK_INTERVAL_MS / 1000.0)
        else:
            await asyncio.sleep(1)


async def main():
    shutdown_event = asyncio.Event()

    def signal_handler(sig):
        logger.info(f"Received signal {sig.name}, shutting down...")
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda s=sig: signal_handler(s))

    health_runner = await start_health_server()

    # FIX BUG 2: ensure topic exists before connecting the producer
    await ensure_topic(REDPANDA_BROKERS, TOPIC)

    producer = AIOKafkaProducer(
        bootstrap_servers=REDPANDA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        
        linger_ms=5,
    )
    for attempt in range(1, 11):
        try:
            await producer.start()
            logger.info(f"Kafka producer connected to {REDPANDA_BROKERS}")
            break
        except Exception as e:
            logger.warning(f"Producer start attempt {attempt}/10 failed: {e}")
            if attempt == 10:
                raise RuntimeError("Failed to start Kafka producer after 10 attempts")
            await asyncio.sleep(2)

    generator       = MockDataGenerator()
    symbols         = generator.symbols
    circuit_breaker = CircuitBreaker(CB_FAILURE_THRESHOLD, CB_RESET_TIMEOUT_SEC)

    tasks = []
    if FINNHUB_API_KEY:
        logger.info("Starting Finnhub ingestion...")
        tasks.append(asyncio.create_task(
            finnhub_producer(producer, circuit_breaker, symbols, shutdown_event)
        ))
        tasks.append(asyncio.create_task(
            mock_fallback_watcher(producer, generator, circuit_breaker, shutdown_event)
        ))
    else:
        logger.info("No API key — using mock data exclusively")
        tasks.append(asyncio.create_task(
            mock_producer(producer, generator, shutdown_event)
        ))

    await shutdown_event.wait()
    logger.info("Shutting down producer...")
    await producer.stop()
    await health_runner.cleanup()
    for task in tasks:
        task.cancel()
    logger.info("Ingestion service stopped")


if __name__ == "__main__":
    asyncio.run(main())
