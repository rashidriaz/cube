// Load test a real Cube container, directly and through cube-server. See the port plan.
// Usage: node load.mjs <direct|front> <identical|unique> [concurrency] [seconds]
// Env: CUBE_SECRET (required), CUBE_CONTAINER, DIRECT_URL, FRONT_URL
import { createHmac } from 'node:crypto';
import { execFile, execFileSync } from 'node:child_process';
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
const body = (worker) => JSON.stringify({
  query: {
    measures: ['sales.count', 'sales.total_amount'],
    dimensions: ['sales.category'],
    order: { 'sales.category': 'asc' },
    limit: 2000 + (scenario === 'unique' ? worker : 0),
  },
});

async function load(worker) {
  const res = await fetch(`${base}/cubejs-api/v1/load`, {
    method: 'POST',
    headers: { authorization: token, 'content-type': 'application/json' },
    body: body(worker),
  });
  const text = await res.text();
  const ok = res.status === 200 && !text.startsWith('{"error"');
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
  let first = await load(w);
  while (!first.ok && first.error.includes('Continue wait')) first = await load(w);
  if (!first.ok) throw new Error(first.error);
}

const idle = await memoryMiB();
let peak = idle;
let done = false;
const sampler = (async () => {
  while (!done) peak = Math.max(peak, await memoryMiB());
})();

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

latencies.sort((a, b) => a - b);
const pct = (p) => Math.round(latencies[Math.floor((latencies.length - 1) * p)] ?? 0);
console.log(JSON.stringify({
  target, scenario, concurrency: Number(concurrency), responseKB: Math.round(bytes / 1024),
  ok: latencies.length, errors, rps: Math.round(latencies.length / elapsed),
  p50: pct(0.5), p95: pct(0.95), p99: pct(0.99),
  cubeIdleMiB: Math.round(idle), cubePeakMiB: Math.round(peak), lastError,
}));
