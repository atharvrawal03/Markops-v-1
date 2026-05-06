import ws from 'k6/ws';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const wsLatency = new Trend('websocket_push_latency');

export const options = {
  vus: 10,
  duration: '30s',
  thresholds: { websocket_push_latency: ['p(99)<50'] },
};

const WS_URL = __ENV.WS_URL || 'ws://websocket-gateway:8080';

export default function () {
  const res = ws.connect(WS_URL, {}, function (socket) {
    let count = 0;
    socket.on('open',    () => console.log('WebSocket connected'));
    socket.on('message', (msg) => {
      try {
        const tick  = JSON.parse(msg);
        wsLatency.add(Date.now() - tick.timestamp * 1000);
        if (++count >= 100) socket.close();
      } catch (e) { console.error('Parse error:', e); }
    });
    socket.on('close', () => console.log(`Received ${count} messages`));
    socket.setTimeout(() => { socket.close(); }, 30000);
  });
  check(res, { 'WebSocket connected': (r) => r && r.status === 101 });
}
