import type { Metadata } from 'next';
import './globals.css';

export const metadata: Metadata = {
  title: 'MARKOPS Core — Real-Time Market Data',
  description: 'Sub-100ms latency streaming market data dashboard',
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body className="antialiased">{children}</body>
    </html>
  );
}
