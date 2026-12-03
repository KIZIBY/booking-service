// Открытая модель нагрузки: запросы приходят с заданной частотой, не дожидаясь ответов.
import http from 'k6/http';
import { check } from 'k6';
import crypto from 'k6/crypto';

const RATE = Number(__ENV.RATE || 100);
const WRITES = Number(__ENV.WRITES || 10);
const BASE = __ENV.BASE || 'http://booking:8080';

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    warmup: { executor: 'constant-arrival-rate', exec: 'read', rate: RATE, timeUnit: '1s',
              duration: '10s', preAllocatedVUs: 50, maxVUs: 400 },
    reads: { executor: 'constant-arrival-rate', exec: 'read', rate: RATE, timeUnit: '1s',
             startTime: '12s', duration: '30s', preAllocatedVUs: 50, maxVUs: 400 },
    writes: { executor: 'constant-arrival-rate', exec: 'write', rate: WRITES, timeUnit: '1s',
              startTime: '12s', duration: '30s', preAllocatedVUs: 10, maxVUs: 100 },
  },
  // Пустые пороги нужны, чтобы метрики по сценарию попали в итог.
  thresholds: {
    'http_req_duration{scenario:reads}': [], 'http_reqs{scenario:reads}': [],
    'http_req_failed{scenario:reads}': [], 'dropped_iterations{scenario:reads}': [],
  },
};

// Ципф (s = 1) по 100 мероприятиям: несколько популярных получают основную долю.
const weights = [];
let total = 0;
for (let i = 1; i <= 100; i++) { total += 1 / i; weights.push(total); }
function zipf() {
  const x = Math.random() * total;
  return weights.findIndex((w) => w >= x) + 1;
}
// Мероприятия создаёт bench/run.py через Events и передаёт их id по порядку популярности.
const EVENTS = (__ENV.EVENT_IDS || '').split(',');
const eventId = (e) => EVENTS[e - 1];
// Та же формула, что в Booking: md5(event_id:section:row:seat) как UUID.
function seatId(event, section, row, seat) {
  const h = crypto.md5(`${event}:${section}:${row}:${seat}`, 'hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

export function read() {
  const res = http.get(`${BASE}/events/${eventId(zipf())}/seats`, { tags: { name: 'seats' } });
  check(res, { ok: (r) => r.status === 200 });
}

export function write() {
  const event = eventId(zipf());
  const section = `S${Math.floor(Math.random() * 10)}`;
  const row = 1 + Math.floor(Math.random() * 20);
  const seat = 1 + Math.floor(Math.random() * 25);
  const id = `${Date.now()}-${__VU}-${__ITER}`;
  http.post(`${BASE}/bookings`,
    JSON.stringify({ event_id: event, seat_ids: [seatId(event, section, row, seat)] }),
    { headers: { 'X-User-Id': 'bench', 'Idempotency-Key': id }, tags: { name: 'create' },
      responseCallback: http.expectedStatuses(201, 409) });
}

export function handleSummary(data) {
  return { stdout: JSON.stringify(data.metrics) };
}
