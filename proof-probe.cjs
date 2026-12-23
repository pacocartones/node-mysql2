const mysql = require('./index.js');
const base = { host: '127.0.0.1', port: 3306 };
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
let log = [];
process.on('uncaughtException', (e) => log.push(`uncaught:${e.code || e.message}`));

async function run(name, config, opts, during) {
  log = [];
  const c = mysql.createConnection({ ...base, ...config });
  if (name.includes('+conn')) c.on('error', (e) => log.push(`connection:${e.code}/${e.errno}`));
  const s = c.createBinlogStream({ serverId: 77, flags: 1, ...opts });
  let events = 0;
  s.on('data', () => events++);
  if (!name.includes('-stream')) s.on('error', (e) => log.push(`stream:${e.code}/${e.errno} fatal=${e.fatal}`));
  s.on('end', () => log.push('stream:end'));
  s.on('close', () => log.push('stream:close'));
  await wait(700);
  if (during) await during(c);
  await wait(700);
  const after = await new Promise((r) => {
    const t = setTimeout(() => r('no answer'), 700);
    c.on('error', () => {});
    c.query('SELECT 1', (e) => { clearTimeout(t); r(e ? `refused: ${e.message}` : 'works'); });
  });
  console.log(`PROBE ${name} | events=${events > 0} | ${log.join(', ') || 'nothing'} | query after: ${after}`);
  c.destroy();
}

(async () => {
  const root = mysql.createConnection({ ...base, user: 'root' }).promise();
  await root.query("CREATE USER IF NOT EXISTS 'norepl'@'%' IDENTIFIED BY ''");
  await root.query("GRANT SELECT ON *.* TO 'norepl'@'%'");
  let file;
  for (const sql of ['SHOW BINARY LOG STATUS', 'SHOW MASTER STATUS']) {
    try { const [r] = await root.query(sql); if (r[0]) { file = r[0].File; break; } } catch {}
  }
  console.log('PROBE current file', file);
  const r = { user: 'root' };
  await run('missing file', r, { filename: 'nope.000999' });
  await run('missing file +conn', r, { filename: 'nope.000999' });
  await run('missing file +conn -stream', r, { filename: 'nope.000999' });
  await run('no privilege', { user: 'norepl' }, { filename: file || 'x.1' });
  await run('no privilege +conn', { user: 'norepl' }, { filename: file || 'x.1' });
  if (file) {
    await run('good stream', r, { filename: file, binlogPos: 4 });
    await run('killed while streaming +conn', r, { filename: file, binlogPos: 4, flags: 0 }, (c) => root.query('KILL ' + c.threadId));
  }
  await root.end();
  process.exit(0);
})().catch((e) => { console.log('PROBE failed', e); process.exit(0); });
