'use client';

import { useMemo } from 'react';
import { LineChart, Line, ResponsiveContainer, YAxis } from 'recharts';

interface Tick {
  symbol: string;
  price: number;
  change: number;
  changePercent: number;
  volume: number;
  timestamp: number;
}

interface TickerCardProps {
  tick:       Tick;
  history:    number[];
  flashState: 'none' | 'green' | 'red';
}

export default function TickerCard({ tick, history, flashState }: TickerCardProps) {
  const isPositive = tick.change >= 0;

  // FIX BUG 11: use tick.price directly — the old displayPrice useState
  // was immediately set to tick.price in a useEffect, identical to this
  // but with an extra render on every tick update.
  const displayPrice = tick.price;

  const data = useMemo(
    () => history.map((price, i) => ({ index: i, price })),
    [history],
  );

  const flashClass =
    flashState === 'green' ? 'animate-flash-green' :
    flashState === 'red'   ? 'animate-flash-red'   : '';

  const formatVolume = (v: number) => {
    if (v >= 1_000_000_000) return `${(v / 1_000_000_000).toFixed(2)}B`;
    if (v >= 1_000_000)     return `${(v / 1_000_000).toFixed(2)}M`;
    if (v >= 1_000)         return `${(v / 1_000).toFixed(1)}K`;
    return v.toString();
  };

  return (
    <div className={`
      relative bg-slate-800/80 backdrop-blur-sm rounded-xl p-5
      border border-slate-700/50 hover:border-slate-600/80
      transition-all duration-200 hover:shadow-lg hover:shadow-slate-900/50
      ${flashClass}
    `}>
      <div className="flex justify-between items-start mb-3">
        <div>
          <h3 className="text-lg font-bold tracking-tight text-slate-100">{tick.symbol}</h3>
          <span className="text-xs text-slate-500 font-mono">
            {new Date(tick.timestamp * 1000).toLocaleTimeString()}
          </span>
        </div>
        <div className={`
          px-2.5 py-1 rounded-lg text-sm font-bold font-mono
          ${isPositive
            ? 'bg-emerald-500/10 text-emerald-400 border border-emerald-500/20'
            : 'bg-rose-500/10 text-rose-400 border border-rose-500/20'}
        `}>
          {isPositive ? '+' : ''}{tick.changePercent.toFixed(2)}%
        </div>
      </div>

      <div className="mb-1">
        <span className="text-3xl font-bold font-mono text-slate-50 tracking-tight">
          ${displayPrice.toLocaleString('en-US', {
            minimumFractionDigits: 2,
            maximumFractionDigits: 2,
          })}
        </span>
      </div>

      <div className="mb-3">
        <span className={`text-sm font-mono font-medium ${isPositive ? 'text-emerald-400' : 'text-rose-400'}`}>
          {isPositive ? '+' : ''}{tick.change.toFixed(2)}
        </span>
      </div>

      <div className="text-xs text-slate-500 font-mono mb-4">
        Vol: {formatVolume(tick.volume)}
      </div>

      {/* FIX BUG 12: animationDuration={0} prevents re-animation jank at 5Hz */}
      <div className="h-14 -mx-1">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data}>
            <YAxis domain={['dataMin', 'dataMax']} hide />
            <Line
              type="monotone"
              dataKey="price"
              stroke={isPositive ? '#34d399' : '#fb7185'}
              strokeWidth={2}
              dot={false}
              animationDuration={0}
              isAnimationActive={false}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}
