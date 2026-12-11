// 本番の build で、対話の口の patch の確かめが外せないこと(設計 06「鷹野の裁き」)。
// - 本番の shipment(build/erlang-shipment)に、確かめを外す module(dleam_ws_unpatched)が無い
// - 本番の shipment の前段は、patch の無い台(素の PGDG)では口を閉じる(0A000)。patch の台なら開く
// - 素の PG の台でテナントが placeholder(dleam.protect_synchronous_commit = on)を role に置いても閉じる
//
//   node ws_guard.mjs <shipment の dir> [--patched]   env:FRONT_A、CLUSTER
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { strictEqual, ok } from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { driver, step, done, rejectsCode, setupTenant, tenantUrl, sqlOn, sh } from './ws_common.mjs';

const shipment = process.argv[2];
const patched = process.argv.includes('--patched');
setupTenant();
const d = await driver('1.1.0');

await step('本番の shipment に確かめを外す module が無い(dleam_ws は在る)', async () => {
  ok(existsSync(join(shipment, 'dleam_front/ebin/dleam_ws.beam')), 'dleam_ws.beam is missing');
  strictEqual(existsSync(join(shipment, 'dleam_front/ebin/dleam_ws_unpatched.beam')), false);
});

await step(patched ? 'patch の台では本番の build で口が開く' : '素の PG の台では本番の build の口が 0A000 で閉じる', async () => {
  const c = new d.Client({ connectionString: tenantUrl() });
  c.on('error', () => {});
  if (patched) {
    await c.connect();
    strictEqual((await c.query('select 1 as one')).rows[0].one, 1);
    await c.end();
    return;
  }
  const e = await rejectsCode(c.connect().then(() => c.query('select 1')), '0A000');
  ok(/dleam-synccommit/.test(e.message), e.message);
});

await step(patched ? '(patch の台:placeholder の段は素の PG の台だけ)' : '素の PG の台で role の既定に placeholder(dleam.protect_synchronous_commit = on)があっても 0A000 で閉じる', async () => {
  if (patched) return;
  // テナントの権限では placeholder を role に置けない(PG 18:permission denied to set parameter)。最悪の場合として
  // superuser が role の既定に置く。その状態で、テナントの login の session には current_setting が on に見え、
  // pg_settings には行が無い
  sqlOn('a', 'alter role t_ws set dleam.protect_synchronous_commit = on');
  const seen = execFileSync('psql', ['-X', '-tA', '-h', sh(['sock']), '-p', String(process.env.DLEAM_PORT_A ?? 61811),
    '-U', 't_ws', '-d', 'ws_db', '-c', "select current_setting('dleam.protect_synchronous_commit', true) || ',' || "
      + "(select count(*) from pg_settings where name = 'dleam.protect_synchronous_commit')"],
    { encoding: 'utf8', env: { ...process.env, PGPASSWORD: 'ws-pass' } }).trim();
  strictEqual(seen, 'on,0');
  try {
    const c = new d.Client({ connectionString: tenantUrl() });
    c.on('error', () => {});
    const e = await rejectsCode(c.connect().then(() => c.query('select 1')), '0A000');
    ok(/dleam-synccommit/.test(e.message), e.message);
  } finally {
    sqlOn('a', 'alter role t_ws reset dleam.protect_synchronous_commit');
  }
});

done('ws guard');
