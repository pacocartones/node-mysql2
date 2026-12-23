const mysql = require('./index.js');
const base = { host: '127.0.0.1', port: 3306 };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
let log = [];
process.on('uncaughtException', (e) => log.push(`uncaught:${e.code || e.message}`));
async function run(name, user, opts, { pool, queue, during, connListener = true } = {}) {
  log = [];
  const p = pool && mysql.createPool({ ...base, user, connectionLimit: 1 });
  const c = p ? await new Promise((r, j) => p.getConnection((e, x) => (e ? j(e) : r(x)))) : mysql.createConnection({ ...base, user });
  if (connListener) c.on('error', (e) => log.push(`connection:${e.errno || e.code}`));
  if (queue) {
    const method = queue === 'dump' ? '_binlogDump' : '_registerSlave';
    const original = c[method];
    c[method] = function (...a) {
      const cmd = original.apply(this, a);
      this.query('SELECT 2', (e) => log.push(`queued:${e ? e.code || e.message : 'works'}`));
      return cmd;
    };
  }
  const s = c.createBinlogStream({ serverId: 77, flags: 1, ...opts });
  let events = 0;
  s.on('data', () => events++);
  s.on('error', (e) => log.push(`stream:${e.errno || e.code}`));
  s.on('end', () => log.push('stream:end'));
  await wait(900);
  if (during) { await during(c); await wait(900); }
  console.log(`R70 ${name} | events=${events > 0} | ${log.join(', ') || 'nothing'} | state ${c.state}`);
  c.destroy();
  if (p) p.end(() => {});
}
(async () => {
  const root = mysql.createConnection({ ...base, user: 'root' }).promise();
  await root.query("CREATE USER IF NOT EXISTS 'norepl'@'%' IDENTIFIED BY ''");
  await root.query("GRANT SELECT ON *.* TO 'norepl'@'%'");
  let file;
  for (const sql of ['SHOW BINARY LOG STATUS', 'SHOW MASTER STATUS']) {
    try { const [r] = await root.query(sql); if (r[0]) { file = r[0].File; break; } } catch {}
  }
  const missing = { filename: 'nope.000999' };
  for (const pool of [false, true]) for (const connListener of [true, false]) {
    const n = `${pool ? 'pool' : 'connection'}${connListener ? '' : ' no connection listener'}`;
    await run(`${n}, query queued behind the refused dump`, 'root', missing, { pool, connListener, queue: 'dump' });
    await run(`${n}, query queued behind the refused register`, 'norepl', missing, { pool, connListener, queue: 'register' });
  }
  if (file) {
    await run('good stream', 'root', { filename: file, binlogPos: 4 });
    await run('good stream, pool', 'root', { filename: file, binlogPos: 4 }, { pool: true });
    await run('killed while streaming', 'root', { filename: file, binlogPos: 4, flags: 0 }, { during: (c) => root.query('KILL ' + c.threadId) });
  }
  await root.end();
  process.exit(0);
})().catch((e) => { console.log('R70 failed', e); process.exit(1); });
