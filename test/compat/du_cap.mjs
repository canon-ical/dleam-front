// Free の 1 日の DU の上限(limits 便)を対話の口(/v2)で見る小さな台本(infra/ops/test/run.sh の試し 19 が打つ)。
//   node du_cap.mjs once <port> <user> <password> <db>          新しい session で select 1:ok か、断りの SQLSTATE を 1 行
//   node du_cap.mjs hold <port> <user> <password> <db> <file>   session を張って select 1 → <file> が出来るまで待つ → 同じ session で select 1。2 行
import { driver, rawSession } from './ws_common.mjs';

const [mode, port, user, password, db, file] = process.argv.slice(2);
const d = await driver('1.1.0');
const url = `postgres://${user}:${encodeURIComponent(password)}@127.0.0.1:${port}/${db}`;
const one = async client => {
  try { await client.query('select 1 as one'); return 'ok'; } catch (e) { return e.code || ('error:' + String(e.message ?? e).replace(/\s+/g, ' ').slice(0, 160)); }
};
const pool = new d.Pool({ connectionString: url, max: 1 });
pool.on('error', () => {});
try {
  if (mode === 'once') {
    // 新しい session:startup と password の後に届いた最初の ErrorResponse の SQLSTATE(driver の Pool は startup の FATAL を
    // 未処理の error で投げるので、生の session で読む。ws_common の rawSession)
    try {
      const raw = await rawSession({ port: Number(port), user, database: db, pass: password });
      const q = Buffer.from('select 1\0'), head = Buffer.alloc(5);
      head[0] = 0x51; head.writeInt32BE(q.length + 4, 1);
      raw.send([head, q]);
      const msgs = await raw.until();
      raw.close();
      const err = raw.errors(msgs)[0];
      console.log(err ? err.C : 'ok');
    } catch (e) { console.log(e.code || ('error:' + String(e.message ?? e).replace(/\s+/g, ' ').slice(0, 160))); }
  } else if (mode === 'hold') {
    const client = await pool.connect();
    console.log(await one(client));
    const { existsSync } = await import('node:fs');
    for (let i = 0; i < 600 && !existsSync(file); i++) await new Promise(r => setTimeout(r, 100));
    console.log(await one(client)); client.release();
  }
} finally { await pool.end().catch(() => {}); }
process.exit(0);
