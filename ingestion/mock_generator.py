import random
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

@dataclass
class TickerConfig:
    symbol: str
    base_price: float
    volatility: float
    drift: float
    volume_base: int
    volume_variance: int

DEFAULT_TICKERS = [
    TickerConfig("AAPL",    175.0,     0.015, 0.0003, 45_000_000,     20_000_000),
    TickerConfig("TSLA",    240.0,     0.025, 0.0005, 80_000_000,     30_000_000),
    TickerConfig("NVDA",    460.0,     0.022, 0.0008, 35_000_000,     15_000_000),
    TickerConfig("MSFT",    370.0,     0.012, 0.0004, 25_000_000,     10_000_000),
    TickerConfig("AMZN",    130.0,     0.018, 0.0003, 40_000_000,     18_000_000),
    TickerConfig("GOOGL",   140.0,     0.016, 0.0003, 22_000_000,     10_000_000),
    TickerConfig("META",    300.0,     0.020, 0.0004, 18_000_000,      8_000_000),
    TickerConfig("NFLX",    440.0,     0.019, 0.0003,  6_000_000,      3_000_000),
    TickerConfig("AMD",     105.0,     0.024, 0.0006, 50_000_000,     20_000_000),
    TickerConfig("BTC-USD", 42000.0,   0.035, 0.0010, 15_000_000_000,  5_000_000_000),
]

class MockDataGenerator:
    def __init__(self, tickers: Optional[List[TickerConfig]] = None):
        self.tickers = tickers or DEFAULT_TICKERS
        self.state: Dict[str, dict] = {}
        self._init_state()

    def _init_state(self):
        random.seed(int(time.time()))
        for cfg in self.tickers:
            self.state[cfg.symbol] = {
                "price":      cfg.base_price * (1 + random.gauss(0, 0.01)),
                "prev_price": cfg.base_price,
                "volume":     random.randint(cfg.volume_base // 10, cfg.volume_base // 5),
                "cfg":        cfg,
            }

    @property
    def symbols(self) -> List[str]:
        return [cfg.symbol for cfg in self.tickers]

    def generate_tick(self, symbol: str) -> dict:
        state = self.state[symbol]
        cfg   = state["cfg"]
        dt    = 1 / (252 * 6.5 * 60 * 60)
        shock = random.gauss(0, 1)
        price_change = state["price"] * (cfg.drift * dt + cfg.volatility * (dt ** 0.5) * shock)
        new_price    = max(state["price"] + price_change, 0.01)
        new_price    = round(new_price, 2 if new_price < 1000 else 0)
        volume = (
            random.randint(cfg.volume_variance, cfg.volume_variance * 3)
            if random.random() < 0.05
            else random.randint(100, cfg.volume_variance // 10)
        )
        state["prev_price"] = state["price"]
        state["price"]      = new_price
        state["volume"]    += volume
        return {
            "symbol":     symbol,
            "price":      new_price,
            "prev_price": state["prev_price"],
            "volume":     volume,
            "timestamp":  time.time(),
        }

    def generate_batch(self) -> List[dict]:
        return [self.generate_tick(cfg.symbol) for cfg in self.tickers]
