'use client';

import { useEffect, useState, useRef, useCallback } from 'react';
import TickerCard from './TickerCard';

interface Tick {
  symbol: string;
  price: number;
  change: number;
  changePercent: number;
  volume: number;
  timestamp: number;
}

type FlashState = 'none' | 'green' | 'red';
type FlashMap   = Record<string, FlashState>;

const WS_URL            = process.env.NEXT_PUBLIC_WS_URL  || 'ws://localhost:8080';
const API_URL           = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8000';
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS  = 30_000;
const FLASH_DURATION_MS = 600;

export default function Dashboard() {
  const [ticks,            setTicks]            = useState<Record<string, Tick>>({});
  const [history,          setHistory]          = useState<Record<string, number[]>>({});
  const [connected,        setConnected]        = useState(false);
  const [connecting,       setConnecting]       = useState(false);
  const [latency,          setLatency]          = useState<number | null>(null);
  const [flashMap,         setFlashMap]         = useState<FlashMap>({});
  const [messagesReceived, setMessagesReceived] = useState(0);

  const wsRef               = useRef<WebSocket | null>(null);
  const reconnectAttemptRef = useRef(0);
  const reconnectTimerRef   = useRef<ReturnType<typeof setTimeout> | null>(null);
  // FIX BUG 9: ref-based connecting guard — never stale inside callbacks
  const connectingRef       = useRef(false);
  // FIX BUG 8: per-symbol timer map so one symbol's timeout can't cancel another's flash
  const flashTimersRef      = useRef<Map<string, ReturnType<typeof setTimeout>>>(new Map());
  // FIX BUG 10: stable ref so scheduleReconnect always calls latest connect()
  const connectRef          = useRef<() => void>(() => {});

  const setConnectingBoth = (v: boolean) => {
    connectingRef.current = v;
    setConnecting(v);
  };

  // FIX BUG 8: each symbol gets its own independent flash timer
  const triggerFlash = useCallback((symbol: string, direction: FlashState) => {
    if (direction === 'none') return;
    const existing = flashTimersRef.current.get(symbol);
    if (existing) clearTimeout(existing);
    setFlashMap((prev) => ({ ...prev, [symbol]: direction }));
    const timer = setTimeout(() => {
      setFlashMap((prev) => {
        const next = { ...prev };
        if (next[symbol] === direction) delete next[symbol];
        return next;
      });
      flashTimersRef.current.delete(symbol);
    }, FLASH_DURATION_MS);
    flashTimersRef.current.set(symbol, timer);
  }, []);

  const fetchInitialData = useCallback(async () => {
    try {
      const res = await fetch(`${API_URL}/quotes`);
      if (!res.ok) return;
      const data = await res.json();
      const tickMap: Record<string, Tick>     = {};
      const histMap: Record<string, number[]> = {};
      data.quotes.forEach((q: Tick) => {
        tickMap[q.symbol] = q;
        histMap[q.symbol] = [q.price];
      });
      setTicks(tickMap);
      setHistory(histMap);
    } catch (e) {
      console.error('Failed to fetch initial data:', e);
    }
  }, []);

  // FIX BUG 10: scheduleReconnect calls connect via ref — no circular dep
  const scheduleReconnect = useCallback(() => {
    if (reconnectTimerRef.current) return;
    const delay = Math.min(
      RECONNECT_BASE_MS * Math.pow(2, reconnectAttemptRef.current),
      RECONNECT_MAX_MS,
    );
    reconnectAttemptRef.current += 1;
    reconnectTimerRef.current = setTimeout(() => {
      reconnectTimerRef.current = null;
      connectRef.current();
    }, delay);
  }, []);

  // FIX BUG 9: guard uses connectingRef (always current) not stale state
  const connect = useCallback(() => {
    if (wsRef.current?.readyState === WebSocket.OPEN) return;
    if (connectingRef.current) return;
    setConnectingBoth(true);
    try {
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;
      ws.onopen = () => {
        setConnected(true);
        setConnectingBoth(false);
        reconnectAttemptRef.current = 0;
      };
      ws.onmessage = (event) => {
        try {
          const tick: Tick = JSON.parse(event.data);
          setLatency(Date.now() - tick.timestamp * 1000);
          setMessagesReceived((prev) => prev + 1);
          setTicks((prev) => {
            const prevTick = prev[tick.symbol];
            if (prevTick) {
              if      (tick.price > prevTick.price) triggerFlash(tick.symbol, 'green');
              else if (tick.price < prevTick.price) triggerFlash(tick.symbol, 'red');
            }
            return { ...prev, [tick.symbol]: tick };
          });
          setHistory((prev) => {
            const h = prev[tick.symbol] || [];
            return { ...prev, [tick.symbol]: [...h, tick.price].slice(-60) };
          });
        } catch (e) {
          console.error('[WS] Parse error:', e);
        }
      };
      ws.onclose = () => {
        setConnected(false);
        setConnectingBoth(false);
        wsRef.current = null;
        scheduleReconnect();
      };
      ws.onerror = () => ws.close();
    } catch (e) {
      console.error('[WS] Connection error:', e);
      setConnectingBoth(false);
      scheduleReconnect();
    }
  }, [scheduleReconnect, triggerFlash]);

  // Keep ref current so scheduleReconnect always calls latest connect()
  useEffect(() => { connectRef.current = connect; }, [connect]);

  // FIX BUG 10: empty dep array — runs once on mount only
  useEffect(() => {
    fetchInitialData();
    connect();
    return () => {
      if (reconnectTimerRef.current) clearTimeout(reconnectTimerRef.current);
      flashTimersRef.current.forEach((t) => clearTimeout(t));
      flashTimersRef.current.clear();
      wsRef.current?.close();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const sortedTicks = Object.values(ticks).sort((a, b) => a.symbol.localeCompare(b.symbol));

  return (
    <div className="min-h-screen bg-gradient-to-b from-slate-950 via-slate-900 to-slate-950 text-white">
      <header className="border-b border-slate-800/60 bg-slate-900/50 backdrop-blur-md sticky top-0 z-50">
        <div className="max-w-7xl mx-auto px-6 py-4 flex items-center justify-between">
          <div className="flex items-center gap-4">
            <div className="flex items-center gap-2">
              <div className="w-8 h-8 rounded-lg bg-gradient-to-br from-emerald-500 to-teal-600 flex items-center justify-center">
                <svg className="w-5 h-5 text-white" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                  <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M13 7h8m0 0v8m0-8l-8 8-4-4-6 6" />
                </svg>
              </div>
              <h1 className="text-xl font-bold tracking-tight">
                MARKOPS <span className="text-slate-400 font-normal">Core</span>
              </h1>
            </div>
            <div className="flex items-center gap-2 px-3 py-1.5 rounded-full bg-slate-800/60 border border-slate-700/50">
              <span className={`w-2 h-2 rounded-full ${
                connected  ? 'bg-emerald-400 animate-pulse' :
                connecting ? 'bg-amber-400 animate-pulse'   : 'bg-rose-400'
              }`} />
              <span className="text-xs font-mono text-slate-400">
                {connected ? 'LIVE' : connecting ? 'CONNECTING...' : 'OFFLINE'}
              </span>
            </div>
          </div>
          <div className="flex items-center gap-4 text-xs font-mono text-slate-500">
            {latency !== null && (
              <span className={
                latency < 50  ? 'text-emerald-400' :
                latency < 100 ? 'text-amber-400'   : 'text-rose-400'
              }>
                {latency.toFixed(0)}ms
              </span>
            )}
            <span>{messagesReceived.toLocaleString()} ticks</span>
            <span>{sortedTicks.length} symbols</span>
          </div>
        </div>
      </header>

      <main className="max-w-7xl mx-auto px-6 py-8">
        {sortedTicks.length === 0 ? (
          <div className="flex flex-col items-center justify-center py-20 text-slate-500">
            <div className="w-12 h-12 border-4 border-slate-700 border-t-emerald-500 rounded-full animate-spin mb-4" />
            <p className="text-lg font-medium">Waiting for market data...</p>
            <p className="text-sm mt-2">Connecting to WebSocket gateway</p>
          </div>
        ) : (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-5 gap-4">
            {sortedTicks.map((tick) => (
              <TickerCard
                key={tick.symbol}
                tick={tick}
                history={history[tick.symbol] || [tick.price]}
                flashState={flashMap[tick.symbol] || 'none'}
              />
            ))}
          </div>
        )}
      </main>

      <footer className="border-t border-slate-800/60 mt-auto">
        <div className="max-w-7xl mx-auto px-6 py-4 flex items-center justify-between text-xs text-slate-600">
          <span>MARKOPS Core — Real-Time Streaming Demo</span>
          <span className="font-mono">Sub-100ms latency</span>
        </div>
      </footer>
    </div>
  );
}
