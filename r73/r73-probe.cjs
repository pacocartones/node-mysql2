// Proof only. Mock server that refuses or drops, and programs that react in different ways.
'use strict';
const { spawnSync } = require('child_process');
const mysql = require('../index.js');

const REGISTER = 0x15;
const DUMP = 0x12;

const startServer = (mode) =>
  new Promise((resolve) => {
    const server = mysql.createServer();
    server.on('connection', (conn) => {
      conn.on('error', () => {});
      conn.serverHandshake({
        protocolVersion: 10,
        serverVersion: '8.3.0',
        connectionId: 1,
        statusFlags: 2,
        characterSet: 33,
        capabilityFlags: 0xffffff & ~2048 & ~32,
      });
      const reply = (write) => {
        conn.sequenceId = 1;
        write();
        conn.sequenceId = 0;
      };
      conn.on('query', (sql) =>
        reply(() => {
          if (/^SELECT/.test(sql)) {
            conn.writeTextResult(
              [{ c: 'NONE' }],
              [
                {
                  catalog: 'def',
                  schema: '',
                  table: '',
                  orgTable: '',
                  name: 'c',
                  orgName: '',
                  characterSet: 33,
                  columnLength: 15,
                  columnType: 253,
                  flags: 0,
                  decimals: 0,
                },
              ]
            );
          } else conn.writeOk();
        })
      );
      conn.on('quit', () => conn.stream.end());
      conn.on('packet', (_p, known, code) => {
        if (known) return;
        if (code === REGISTER && mode === 'drop-register') return conn.stream.destroy();
        if (code === DUMP && mode === 'drop-dump') return conn.stream.destroy();
        reply(() => {
          if (code === REGISTER && mode === 'refuse-register') {
            return conn.writeError({ code: 1045, message: 'no' });
          }
          if (code === DUMP && mode === 'refuse-dump') {
            conn.writeError({ code: 1236, message: 'no file' });
            return conn.stream.end();
          }
          if (code === REGISTER) return conn.writeOk();
        });
      });
    });
    server.listen(0, '127.0.0.1', () => resolve(server));
  });

const opts = { serverId: 7, filename: 'x.1', flags: 1 };
const say = (...a) => console.log(...a);
const code = (e) => e && (e.code || e.message);

const programs = {
  'plain, handler does nothing': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => say('stream', code(e)));
  },
  'plain, handler calls end()': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => {
      say('stream', code(e));
      conn.end();
    });
  },
  'plain, handler calls end(cb)': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => {
      say('stream', code(e));
      conn.end((err) => say('end cb', err ? err.message : 'ok'));
    });
  },
  'plain, handler calls destroy()': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => {
      say('stream', code(e));
      conn.destroy();
    });
  },
  'plain, connection handler calls end()': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => say('stream', code(e)));
    conn.once('error', (e) => {
      say('connection', code(e));
      conn.end(() => say('end cb'));
    });
  },
  'promise, handler awaits end()': async (c) => {
    const conn = await require('../promise.js').createConnection(c);
    conn.createBinlogStream(opts).on('error', async (e) => {
      say('stream', code(e));
      await conn.end();
      say('ended');
    });
  },
  'two streams': (c) => {
    const conn = mysql.createConnection(c);
    conn.createBinlogStream(opts).on('error', (e) => say('stream 1', code(e)));
    conn.createBinlogStream(opts).on('error', (e) => say('stream 2', code(e)));
  },
};
for (const how of ['release', 'end', 'destroy']) {
  programs[`pool of one, handler calls ${how}(), one waiting`] = (c) => {
    const pool = mysql.createPool({ ...c, connectionLimit: 1 });
    pool.getConnection((err, conn) => {
      if (err) throw err;
      conn.createBinlogStream(opts).on('error', (e) => {
        say('stream', code(e));
        conn[how]();
      });
      pool.query('SELECT 1', (err2) => {
        say('waiting query', err2 ? code(err2) : 'ok');
        pool.query('SELECT 2', (err3) => {
          say('next query', err3 ? code(err3) : 'ok', 'open', pool._allConnections.length);
          pool.end();
        });
      });
    });
  };
}

const modes = ['refuse-register', 'refuse-dump', 'drop-register', 'drop-dump'];
if (process.argv[2] === 'one') {
  const [, , , mode, name] = process.argv;
  startServer(mode).then((server) => {
    server._server.unref();
    setTimeout(() => {
      say('STILL OPEN after 4 s');
      process.exit(3);
    }, 4000).unref();
    const port = server._server.address().port;
    programs[name]({ host: '127.0.0.1', port, user: 'u', password: '', ssl: false });
  });
} else {
  for (const mode of modes) {
    for (const name of Object.keys(programs)) {
      const r = spawnSync(process.execPath, [__filename, 'one', mode, name], { encoding: 'utf8', timeout: 15000 });
      const crash = (r.stderr.match(/^(?:\w*Error|RangeError)[^\n]*/m) || [''])[0];
      say(`ROW | ${mode} | ${name} | ${r.stdout.trim().split('\n').join('; ')} | exit ${r.status} ${r.signal || ''} | ${crash}`);
    }
  }
}
