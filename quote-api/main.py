import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import List, Optional

import asyncpg
from fastapi import FastAPI, HTTPException
from prometheus_fastapi_instrumentator import Instrumentator
from redis.asyncio import Redis

REDIS_URL          = os.getenv("REDIS_URL",         "redis://redis:6379")
TIMESCALEDB_URL    = os.getenv("TIMESCALEDB_URL",   "postgresql://postgres:postgres@timescaledb:5432/markops")
API_PORT           = int(os.getenv("API_PORT",      "8000"))
LOG_LEVEL          = os.getenv("LOG_LEVEL",         "INFO")
# FIX BUG 5: how often to probe Redis when it's been marked unavailable
REDIS_RECOVERY_SEC = int(os.getenv("REDIS_RECOVERY_INTERVAL_SEC", "5"))

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("quote-api")

redis_client:        Optional[Redis]        = None
db_pool:             Optional[asyncpg.Pool] = None
redis_available                             = True
redis_fallback_count                        = 0


# FIX BUG 5: probes Redis periodically and flips redis_available back
# to True once it is reachable again — no restart required after a blip.
async def _redis_recovery_task():
    global redis_available
    while True:
        await asyncio.sleep(REDIS_RECOVERY_SEC)
        if not redis_available and redis_client:
            try:
                await redis_client.ping()
                redis_available = True
                logger.info("Redis recovered — restored primary read path")
            except Exception:
                pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, db_pool
    redis_client = Redis.from_url(
        REDIS_URL, decode_responses=True,
        socket_connect_timeout=3, socket_keepalive=True,
        health_check_interval=30,
    )
    try:
        await redis_client.ping()
        logger.info("Redis connected")
    except Exception as e:
        logger.warning(f"Redis unavailable at startup: {e}")
    db_pool = await asyncpg.create_pool(
        TIMESCALEDB_URL, min_size=2, max_size=20, command_timeout=5,
    )
    logger.info("TimescaleDB pool created")
    # FIX BUG 5: start recovery background task
    recovery_task = asyncio.create_task(_redis_recovery_task())
    yield
    recovery_task.cancel()
    if redis_client:
        await redis_client.close()
    if db_pool:
        await db_pool.close()
    logger.info("Quote API shutdown complete")


app = FastAPI(
    title="MARKOPS Quote API",
    description="High-throughput market data API — Redis primary, TimescaleDB fallback",
    version="1.1.0",
    lifespan=lifespan,
)
Instrumentator().instrument(app).expose(app, endpoint="/metrics")


@app.get("/health")
async def health():
    redis_status = "unknown"
    db_status    = "unknown"
    if redis_client:
        try:
            await redis_client.ping()
            redis_status = "healthy"
        except Exception:
            redis_status = "unhealthy"
    if db_pool:
        try:
            async with db_pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            db_status = "healthy"
        except Exception:
            db_status = "unhealthy"
    return {
        "status":          "healthy" if db_status == "healthy" else "degraded",
        "redis":           redis_status,
        "redis_available": redis_available,
        "database":        db_status,
        "fallback_count":  redis_fallback_count,
    }


async def _get_from_redis(symbol: str) -> Optional[dict]:
    global redis_available
    if not redis_client or not redis_available:
        return None
    try:
        data = await redis_client.hgetall(f"ticker:{symbol}")
        if not data:
            return None
        return {
            "symbol":        symbol,
            "price":         float(data.get("price", 0)),
            "change":        float(data.get("change", 0)),
            "changePercent": float(data.get("changePercent", 0)),
            "volume":        int(data.get("volume", 0)),
            "timestamp":     float(data.get("timestamp", 0)),
            "source":        "redis",
        }
    except Exception as e:
        logger.warning(f"Redis read failed for {symbol}: {e}")
        redis_available = False
        return None


async def _get_from_db(symbol: str) -> Optional[dict]:
    if not db_pool:
        return None
    try:
        row = await db_pool.fetchrow(
            "SELECT price, volume, time FROM ticks WHERE symbol = $1 ORDER BY time DESC LIMIT 1",
            symbol,
        )
        if not row:
            return None
        return {
            "symbol":        symbol,
            "price":         row["price"],
            "change":        0.0,
            "changePercent": 0.0,
            "volume":        row["volume"],
            "timestamp":     row["time"].timestamp(),
            "source":        "timescaledb",
        }
    except Exception as e:
        logger.error(f"TimescaleDB fallback failed for {symbol}: {e}")
        return None


async def _get_quote(symbol: str) -> dict:
    global redis_fallback_count
    quote = await _get_from_redis(symbol)
    if quote:
        return quote
    redis_fallback_count += 1
    logger.info(f"Redis fallback #{redis_fallback_count} for {symbol}")
    quote = await _get_from_db(symbol)
    if quote:
        return quote
    raise HTTPException(status_code=404, detail=f"Symbol {symbol} not found")


# FIX BUG 6: use SCAN cursor loop — KEYS is O(N) and blocks Redis
async def _scan_ticker_keys() -> List[str]:
    keys   = []
    cursor = 0
    while True:
        cursor, batch = await redis_client.scan(cursor, match="ticker:*", count=100)
        keys.extend(batch)
        if cursor == 0:
            break
    return keys


@app.get("/quote/{symbol}")
async def get_quote(symbol: str):
    start = time.time()
    quote = await _get_quote(symbol.upper())
    quote["latency_ms"] = round((time.time() - start) * 1000, 3)
    return quote


@app.get("/quotes")
async def get_all_quotes():
    global redis_fallback_count
    start  = time.time()
    quotes = []

    if redis_client and redis_available:
        try:
            # FIX BUG 6: SCAN instead of KEYS
            redis_keys = await _scan_ticker_keys()
        except Exception as e:
            logger.warning(f"Redis SCAN failed: {e}")
            redis_available = False
            redis_keys      = []

        for key in redis_keys:
            symbol = key.split(":", 1)[1]
            try:
                data = await redis_client.hgetall(key)
            except Exception:
                continue
            if data:
                quotes.append({
                    "symbol":        symbol,
                    "price":         float(data.get("price", 0)),
                    "change":        float(data.get("change", 0)),
                    "changePercent": float(data.get("changePercent", 0)),
                    "volume":        int(data.get("volume", 0)),
                    "timestamp":     float(data.get("timestamp", 0)),
                    "source":        "redis",
                })
    else:
        redis_fallback_count += 1
        logger.info(f"Redis fallback #{redis_fallback_count} for /quotes")
        if db_pool:
            rows = await db_pool.fetch(
                "SELECT DISTINCT ON (symbol) symbol, price, volume, time "
                "FROM ticks ORDER BY symbol, time DESC"
            )
            for row in rows:
                quotes.append({
                    "symbol":        row["symbol"],
                    "price":         row["price"],
                    "change":        0.0,
                    "changePercent": 0.0,
                    "volume":        row["volume"],
                    "timestamp":     row["time"].timestamp(),
                    "source":        "timescaledb",
                })

    quotes.sort(key=lambda q: q["symbol"])
    return {
        "quotes":     quotes,
        "count":      len(quotes),
        "latency_ms": round((time.time() - start) * 1000, 3),
    }
