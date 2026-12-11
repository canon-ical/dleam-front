// workerd(wrangler dev)の Worker から、本物の driver の Pool + Kysely で対話の取引を前段の /v2 へ流す。
// slot-focus が動くのは workerd なので、Node の ws でなく workerd の WebSocket で 1 本通す(設計 06「6-2」)。
// 要求ごとに Pool を作って閉じる(slot-focus の createDb と同じ形)
import { Pool, neonConfig } from 'neon-1.1.0';
import { Kysely, PostgresDialect, sql } from 'kysely';

export default {
  async fetch(request, env) {
    neonConfig.useSecureWebSocket = false;
    neonConfig.wsProxy = (host, port) => `${host}:${port}/v2`;
    const pool = new Pool({ connectionString: env.TENANT_URL });
    const errors = [];
    pool.on('error', e => errors.push(e.message));
    const db = new Kysely({ dialect: new PostgresDialect({ pool }) });
    try {
      const name = `workerd-${Date.now()}`;
      const out = await db.transaction().execute(async trx => {
        await sql`select set_config('app.user', ${'w1'}, true)`.execute(trx);
        const { rows: [r] } = await sql`select balance from accounts where id = 1`.execute(trx);
        const qty = r.balance > -1000000 ? 3 : 0;
        await sql`insert into items (name, qty) values (${name}, ${qty})`.execute(trx);
        return qty;
      });
      const { rows: [check] } = await sql`select qty from items where name = ${name}`.execute(db);
      return Response.json({ ok: true, out, qty: check.qty, errors });
    } catch (e) {
      return Response.json({ ok: false, message: String(e.message ?? e), code: e.code ?? null, errors }, { status: 500 });
    } finally {
      await db.destroy();
    }
  },
};
