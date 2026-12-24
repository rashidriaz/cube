// Ranks a .cpuprofile and .heapprofile by area, function and inclusive time.
import { readFileSync } from 'node:fs';

const prefix = process.argv[2];
const read = (ext) => JSON.parse(readFileSync(`${prefix}.${ext}`, 'utf8'));
const area = ({ url, functionName }) => {
  if (!url) return functionName.startsWith('(') ? functionName : '(native/builtin)';
  const m = url.match(/node_modules\/((@[^/]+\/)?[^/]+)/) || url.match(/(packages\/[^/]+)/);
  return m ? m[1] : url.startsWith('node:') ? 'node core' : url;
};
const label = (f) => `${f.functionName || '(anon)'} ${f.url.replace(/.*node_modules\//, '')}:${f.lineNumber + 1}`;
const add = (map, key, value) => map.set(key, (map.get(key) || 0) + value);
const print = (title, map, total, n) => {
  console.log(`\n== ${title}`);
  for (const [k, v] of [...map].sort((a, b) => b[1] - a[1]).slice(0, n)) console.log(`${(100 * v / total).toFixed(1).padStart(5)}%  ${k}`);
};

const cpu = read('cpuprofile');
const byId = new Map(cpu.nodes.map((n) => [n.id, n]));
const parent = new Map(cpu.nodes.flatMap((n) => (n.children || []).map((c) => [c, n.id])));
const areas = new Map();
const self = new Map();
const inclusive = new Map();
let total = 0;
let idle = 0;
cpu.samples.forEach((id, i) => {
  const dt = cpu.timeDeltas[i];
  const frame = byId.get(id).callFrame;
  if (frame.functionName === '(idle)') { idle += dt; return; }
  total += dt;
  add(areas, area(frame), dt);
  add(self, label(frame), dt);
  const seen = new Set();
  for (let n = id; n; n = parent.get(n)) {
    const f = byId.get(n).callFrame;
    if (f.url.includes('@cubejs-backend') || f.url.includes('/packages/cubejs-')) seen.add(label(f));
  }
  for (const k of seen) add(inclusive, k, dt);
});
console.log(`CPU busy ${(total / 1e6).toFixed(1)}s, idle ${(idle / 1e6).toFixed(1)}s`);
print('CPU self by area', areas, total, 14);
print('CPU self by function', self, total, 20);
print('CPU inclusive, Cube functions', inclusive, total, 30);

const allocAreas = new Map();
const allocSelf = new Map();
let bytes = 0;
const walk = (node, caller) => {
  const f = node.callFrame;
  // Attribute native/builtin allocations to the nearest caller that has a script.
  const owner = f.url ? f : caller;
  if (node.selfSize) {
    bytes += node.selfSize;
    add(allocAreas, owner ? area(owner) : area(f), node.selfSize);
    add(allocSelf, `${f.functionName || '(anon)'} <- ${owner ? label(owner) : ''}`, node.selfSize);
  }
  node.children.forEach((c) => walk(c, owner));
};
walk(read('heapprofile').head, null);
console.log(`\nSampled JS heap allocations: ${(bytes / 1e9).toFixed(2)} GB`);
print('Allocations by area', allocAreas, bytes, 14);
print('Allocations by function', allocSelf, bytes, 20);
