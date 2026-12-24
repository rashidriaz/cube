// Load test a real Cube container, directly and through cube-server. See the port plan.
// Usage: node load.mjs <direct|front> <identical|unique> [concurrency] [seconds]
// Env: CUBE_SECRET (required), CUBE_CONTAINER, DIRECT_URL, FRONT_URL
import { createHmac } from 'node:crypto';
import { execFile, execFileSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { promisify } from 'node:util';

const run = promisify(execFile);
const [target = 'direct', scenario = 'identical', concurrency = '100', seconds = '30'] = process.argv.slice(2);
const container = process.env.CUBE_CONTAINER || 'cube-bench';
const direct = process.env.DIRECT_URL || 'http://127.0.0.1:14000';
const base = target === 'front' ? process.env.FRONT_URL || 'http://127.0.0.1:14001' : direct;

const b64 = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
const unsigned = `${b64({ alg: 'HS256', typ: 'JWT' })}.${b64({ exp: Math.floor(Date.now() / 1000) + 3600 })}`;
const token = `${unsigned}.${createHmac('sha256', process.env.CUBE_SECRET).update(unsigned).digest('base64url')}`;

// "unique" gives every worker its own query, so nothing can be coalesced.
// "cold" also changes the offset on every request, so Cube's result cache misses.
let sequence = 0;
const body = (worker) => JSON.stringify({
  query: {
    measures: ['sales.count', 'sales.total_amount'],
    dimensions: ['sales.category'],
    order: { 'sales.category': 'asc' },
    limit: 2000 + (scenario === 'identical' ? 0 : worker),
    offset: scenario === 'cold' ? (sequence++ % 3000) : 0,
  },
});

async function load(worker) {
  const request = body(worker);
  let res;
  let text;
  // Cube answers "Continue wait" for slow queries; clients repeat the same request.
  do {
    res = await fetch(`${base}/cubejs-api/v1/load`, {
      method: 'POST',
      headers: { authorization: token, 'content-type': 'application/json' },
      body: request,
    });
    text = await res.text();
  } while (text.includes('"Continue wait"'));
  const ok =res.status === 200 && !text.startsWith('{"error"');
  return { ok, bytes: text.length, error: ok ? null : `${res.status} ${text.slice(0, 200)}` };
}

async function ready() {
  for (let i = 0; i < 120; i++) {
    try {
      if ((await fetch(`${direct}/readyz`)).ok) return;
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 1000));
  }
  throw new Error('Cube did not become ready');
}

const memoryMiB = async () => {
  const { stdout } = await run('docker', ['stats', '--no-stream', '--format', '{{.MemUsage}}', container]);
  const [, value, unit] = stdout.match(/^([\d.]+)(\w+)/);
  return Number(value) * ({ GiB: 1024, MiB: 1, KiB: 1 / 1024 }[unit]);
};

// Restart for every run, so memory is not carried over from the previous one.
execFileSync('docker', ['restart', container], { stdio: 'ignore' });
await ready();

// Warm Cube's result cache for every query used, one at a time.
for (let w = 0; w < (scenario === 'unique' ? Number(concurrency) : 1); w++) {
  const first = await load(w);
  if (!first.ok) throw new Error(first.error);
}

const idle = await memoryMiB();
let peak = idle;
let done = false;
const sampler = (async () => {
  while (!done) peak = Math.max(peak, await memoryMiB());
})();

// PROFILE=<path prefix> records Node CPU and allocation profiles during the load.
// Cube must run with NODE_OPTIONS=--inspect=0.0.0.0:9229, published on localhost.
const profiler = process.env.PROFILE ? await inspect() : null;
if (profiler) {
  await profiler.send('Profiler.enable');
  await profiler.send('Profiler.start');
  await profiler.send('HeapProfiler.startSampling', {
    samplingInterval: 65536,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
}

async function inspect() {
  const [{ webSocketDebuggerUrl }] = await (await fetch('http://127.0.0.1:9229/json')).json();
  const socket = new WebSocket(webSocketDebuggerUrl);
  await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
  const pending = new Map();
  let id = 0;
  socket.onmessage = ({ data }) => {
    const message = JSON.parse(data);
    pending.get(message.id)?.(message);
  };
  const send = (method, params) => new Promise((resolve, reject) => {
    pending.set(++id, ({ result, error }) => (error ? reject(new Error(error.message)) : resolve(result)));
    socket.send(JSON.stringify({ id, method, params }));
  });
  return { send, close: () => socket.close() };
}

const latencies = [];
let errors = 0;
let lastError = null;
let bytes = 0;
const started = performance.now();
const end = started + Number(seconds) * 1000;
await Promise.all(Array.from({ length: Number(concurrency) }, async (_, worker) => {
  while (performance.now() < end) {
    const t = performance.now();
    const res = await load(worker).catch((e) => ({ ok: false, bytes: 0, error: String(e) }));
    if (res.ok) {
      latencies.push(performance.now() - t);
      bytes = res.bytes;
    } else {
      errors++;
      lastError = res.error;
    }
  }
}));
const elapsed = (performance.now() - started) / 1000;
done = true;
await sampler;

if (profiler) {
  const { profile } = await profiler.send('Profiler.stop');
  const { profile: heap } = await profiler.send('HeapProfiler.stopSampling');
  const { result } = await profiler.send('Runtime.evaluate', {
    expression: 'JSON.stringify(process.memoryUsage())',
    returnByValue: true,
  });
  writeFileSync(`${process.env.PROFILE}.cpuprofile`, JSON.stringify(profile));
  writeFileSync(`${process.env.PROFILE}.heapprofile`, JSON.stringify(heap));
  console.log('memoryUsage', result.value);
  profiler.close();
}

latencies.sort((a, b) => a - b);
const pct = (p) => Math.round(latencies[Math.floor((latencies.length - 1) * p)] ?? 0);
console.log(JSON.stringify({
  target, scenario, concurrency: Number(concurrency), responseKB: Math.round(bytes / 1024),
  ok: latencies.length, errors, rps: Math.round(latencies.length / elapsed),
  p50: pct(0.5), p95: pct(0.95), p99: pct(0.99),
  cubeIdleMiB: Math.round(idle), cubePeakMiB: Math.round(peak), lastError,
}));
