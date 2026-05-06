import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const latencyTrend = new Trend('quote_latency');
const errorRate    = new Rate('errors');

export const options = {
  stages: [
    { duration: '10s', target: 30  },
    { duration: '30s', target: 120 },
    { duration: '10s', target: 180 },
    { duration: '10s', target: 0   },
  ],
  thresholds: {
    http_req_duration: ['p(99)<85'],
    http_req_failed:   ['rate<0.01'],
    errors:            ['rate<0.01'],
  },
};

const API_URL = __ENV.API_URL || 'http://quote-api:8000';
const SYMBOLS = ['AAPL','TSLA','NVDA','MSFT','AMZN','GOOGL','META','NFLX','AMD','BTC-USD'];

export default function () {
  const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
  const start  = Date.now();
  const res    = http.get(`${API_URL}/quote/${symbol}`);
  latencyTrend.add(Date.now() - start);

  const success = check(res, {
    'status is 200':      (r) => r.status === 200,
    'response has price': (r) => r.json('price') !== undefined,
    'latency < 85ms':     (r) => r.timings.waiting < 85,
  });
  errorRate.add(!success);

  if (Math.random() < 0.1) {
    const batchRes = http.get(`${API_URL}/quotes`);
    check(batchRes, {
      'batch status is 200':   (r) => r.status === 200,
      'batch returns quotes':  (r) => r.json('count') > 0,
    });
  }
  sleep(0.05);
}
