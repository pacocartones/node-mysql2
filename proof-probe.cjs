const mysql = require('./index.js');
const base = { host: '127.0.0.1', port: 3306 };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
let log = [];
process.on('uncaughtException', (e) => log.push(`uncaught:${e.code || e.message}`));
const missing = { filename: 'nope.000999' };

async function run(kind, listen, user, opts) {
  log = [];
  let c, pool, target;
  if (kind.startsWith('pool')) {
    pool = mysql.createPool({ ...base, user, connectionLimit: 1 });
    c = kind === 'pool promise' ? await pool.promise().getConnection() : await new Promise((r, j) => pool.getConnection((e, x) => (e ? j(e) : r(x))));
  } else {
    c = mysql.createConnection({ ...base, user });
    if (kind === 'promise') c = c.promise();
  }
  target = c;
  if (listen.includes('conn')) target.on('error', (e) => log.push(`connection:${e.errno || e.code}`));
  target.on('end', () => log.push('connection:end'));
  const s = c.createBinlogStream({ serverId: 77, flags: 1, ...opts });
  let events = 0;
  s.on('data', () => events++);
  if (listen.includes('stream')) s.on('error', (e) => { log.push(`stream:${e.errno || e.code}`); if (listen.includes('release')) c.release(); });
  if (listen.includes('queued')) c.query('SELECT 2', (e) => log.push(`queued query:${e ? e.code || e.message : 'works'}`));
  s.on('close', () => log.push('stream:close'));
  await wait(900);
  let after = '';
  if (pool) {
    after = await Promise.race([
      new Promise((r) => pool.query('SELECT 1', (e) => r(e ? `refused: ${e.message}` : 'works'))),
      wait(900).then(() => 'waits: the connection was not given back'),
    ]);
  }
  console.log(`R70 ${kind} | listens on ${listen.join('+') || 'nothing'} | ${user} ${opts.filename} | events=${events > 0} | ${log.join(', ') || 'nothing'} | next pool query: ${after}`);
  c.destroy();
  if (pool) pool.end(() => {});
}

(async () => {
  const root = mysql.createConnection({ ...base, user: 'root' }).promise();
  await root.query("CREATE USER IF NOT EXISTS 'norepl'@'%' IDENTIFIED BY ''");
  await root.query("GRANT SELECT ON *.* TO 'norepl'@'%'");
  let file;
  for (const sql of ['SHOW BINARY LOG STATUS', 'SHOW MASTER STATUS']) {
    try { const [r] = await root.query(sql); if (r[0]) { file = r[0].File; break; } } catch {}
  }
  for (const kind of ['connection', 'promise', 'pool', 'pool promise'])
    for (const listen of [[], ['stream'], ['conn'], ['stream', 'conn'], ['stream', 'release'], ['stream', 'queued']]) {
      if (listen.includes('release') && !kind.startsWith('pool')) continue;
      if (listen.includes('queued') && kind.includes('promise')) continue;
      for (const user of ['root', 'norepl']) await run(kind, listen, user, missing);
    }
  if (file) for (const kind of ['connection', 'pool']) await run(kind, ['stream', 'conn'], 'root', { filename: file, binlogPos: 4 });
  await root.end();
  process.exit(0);
})().catch((e) => { console.log('R70 failed', e); process.exit(1); });
