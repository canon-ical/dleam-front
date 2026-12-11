// matrix.sh の出力(JSON)を Markdown の表にする。  node summarize.mjs <outdir>
import { readdirSync, readFileSync } from 'node:fs';

const dir = process.argv[2];
const runs = readdirSync(dir).filter(f => /^e\d-.*\.json$/.test(f)).sort()
  .map(f => JSON.parse(readFileSync(`${dir}/${f}`, 'utf8')));
const fmt = x => x === null || x === undefined ? '-' : String(x);
const status = s => Object.entries(s).sort().map(([k, v]) => `${k}:${v}`).join(' ');

console.log('| run | 台の CPU | 軽い側 n | p50 ms | p90 ms | p99 ms | max ms | 軽い側の status | 重い側 n | 重い側 p50 ms | 重い側の status |');
console.log('|---|---|---|---|---|---|---|---|---|---|---|');
for (const r of runs) {
  const h = r.heavy_result;
  console.log(`| ${r.label} | ${r.cpus || '-'} | ${r.light.n} | ${fmt(r.light.p50)} | ${fmt(r.light.p90)} | ${fmt(r.light.p99)} | ${fmt(r.light.max)} | ${status(r.light.status)} | ${h ? h.n : '-'} | ${h ? fmt(h.p50) : '-'} | ${h ? status(h.status) : '-'} |`);
}
console.log('');
console.log('前段が記録した 1 要求あたりの CPU と枠の待ち(meter.request、テナントごとの中央値):');
console.log('');
console.log('| run | tenant | result | limit_hit | n | backend CPU p50 ms | backend CPU max ms | 枠の待ち p50 ms | 枠の待ち max ms |');
console.log('|---|---|---|---|---|---|---|---|---|');
for (const r of runs) {
  for (const m of r.meter) {
    console.log(`| ${r.label} | ${m.database} | ${m.result} | ${m.limit_hit || '-'} | ${m.n} | ${fmt(m.cpu_ms_p50)} | ${fmt(m.cpu_ms_max)} | ${fmt(m.queue_ms_p50)} | ${fmt(m.queue_ms_max)} |`);
  }
}
