import { afterEach, describe, expect, test } from 'bun:test';
import {
  MissingClientError,
  connectClients,
  createHarnessHandler,
  ensureS3Bucket,
  parseHarnessConfig,
  validateClientsForWorkloads,
} from './harness.mjs';

function createMockClients({ pg = true, s3 = true, valkey = true } = {}) {
  const calls = {
    sqlUnsafe: [],
    sqlQueries: [],
    s3Put: [],
    s3Get: [],
    redisSend: [],
    redisGet: [],
    ensureBucket: 0,
  };
  const pgStore = new Map();
  const s3Store = new Map();
  const kvStore = new Map();

  let sqlPool = null;
  if (pg) {
    const tagged = async (strings, ...values) => {
      const text = strings.join('?').trim();
      calls.sqlQueries.push({ text, values });
      if (text.startsWith('INSERT INTO wc_point')) {
        pgStore.set(Number(values[0]), String(values[1]));
        return [];
      }
      if (text.startsWith('SELECT val FROM wc_point')) {
        const id = Number(values[0]);
        return pgStore.has(id) ? [{ val: pgStore.get(id) }] : [];
      }
      return [];
    };
    tagged.unsafe = async (sql) => {
      calls.sqlUnsafe.push(sql);
      return [];
    };
    sqlPool = tagged;
  }

  const s3Client = s3
    ? {
        file(key) {
          return {
            async write(bytes) {
              const buf = bytes instanceof Uint8Array ? bytes : new TextEncoder().encode(String(bytes));
              calls.s3Put.push({ key, bytes: buf.byteLength });
              s3Store.set(key, buf);
            },
            async exists() {
              calls.s3Get.push({ key, op: 'exists' });
              return s3Store.has(key);
            },
            async bytes() {
              calls.s3Get.push({ key, op: 'bytes' });
              if (!s3Store.has(key)) {
                const err = new Error('The specified key does not exist.');
                err.name = 'S3Error';
                err.code = 'NoSuchKey';
                throw err;
              }
              return s3Store.get(key);
            },
          };
        },
      }
    : null;

  const redis = valkey
    ? {
        async connect() {},
        async send(cmd, args) {
          calls.redisSend.push({ cmd, args });
          if (cmd === 'PING') return 'PONG';
          if (cmd === 'EVAL') {
            const [, , key, val] = args;
            kvStore.set(key, val);
            return val;
          }
          throw new Error(`unexpected redis cmd: ${cmd}`);
        },
        async get(key) {
          calls.redisGet.push(key);
          return kvStore.has(key) ? kvStore.get(key) : null;
        },
      }
    : null;

  const ensureBucket = async () => {
    if (!s3) throw new MissingClientError('s3 client is not configured');
    calls.ensureBucket += 1;
  };

  return {
    clients: { sqlPool, s3Client, redis },
    calls,
    pgStore,
    s3Store,
    kvStore,
    ensureBucket,
  };
}

const serversToClose = [];
afterEach(() => {
  while (serversToClose.length > 0) {
    serversToClose.pop().stop(true);
  }
});

describe('worker_cross harness normal 3-backend flow', () => {
  test('serves /init, /pg/point, /s3/obj, /valkey/lua, /valkey/kv, and /composite identically', async () => {
    const { clients, calls, pgStore, s3Store, kvStore, ensureBucket } = createMockClients();
    const fetch = createHarnessHandler({
      config: { workloads: ['pg_point_rw', 's3_small_mid_rw', 'valkey_kv_lua', 'composite_biz'] },
      clients,
      ensureBucket,
    });

    const initRes = await fetch(new Request('http://localhost/init', { method: 'POST' }));
    expect(initRes.status).toBe(200);
    expect(await initRes.json()).toEqual({ ok: true, op: 'init' });
    expect(calls.ensureBucket).toBe(1);
    expect(calls.sqlUnsafe.length).toBe(1);
    expect(calls.redisSend[0]).toEqual({ cmd: 'PING', args: [] });

    const pgSetRes = await fetch(
      new Request('http://localhost/pg/point?id=7', {
        method: 'POST',
        body: JSON.stringify({ id: 7, val: 'v_7' }),
      })
    );
    expect(pgSetRes.status).toBe(200);
    expect(await pgSetRes.json()).toEqual({ ok: true, op: 'pg_set', id: 7, val: 'v_7' });

    const pgGetRes = await fetch(new Request('http://localhost/pg/point?id=7', { method: 'GET' }));
    expect(pgGetRes.status).toBe(200);
    expect(await pgGetRes.json()).toEqual({ ok: true, op: 'pg_get', id: 7, val: 'v_7' });

    const s3PutRes = await fetch(
      new Request('http://localhost/s3/obj/k_7', {
        method: 'PUT',
        body: 'hello-s3',
      })
    );
    expect(s3PutRes.status).toBe(200);
    expect(await s3PutRes.json()).toEqual({ ok: true, op: 's3_put', key: 'k_7', bytes: 8 });

    const s3GetRes = await fetch(new Request('http://localhost/s3/obj/k_7', { method: 'GET' }));
    expect(s3GetRes.status).toBe(200);
    expect(await s3GetRes.json()).toEqual({ ok: true, op: 's3_get', key: 'k_7', found: true, bytes: 8 });
    expect(calls.s3Get).toEqual([{ key: 'k_7', op: 'bytes' }]);

    const s3MissingRes = await fetch(new Request('http://localhost/s3/obj/k_missing', { method: 'GET' }));
    expect(s3MissingRes.status).toBe(200);
    expect(await s3MissingRes.json()).toEqual({ ok: true, op: 's3_get', key: 'k_missing', found: false, bytes: 0 });
    expect(calls.s3Get).toEqual([
      { key: 'k_7', op: 'bytes' },
      { key: 'k_missing', op: 'bytes' },
    ]);

    const vkLuaRes = await fetch(
      new Request('http://localhost/valkey/lua', {
        method: 'POST',
        body: JSON.stringify({ key: 'wc:vk:7', val: 'v_7' }),
      })
    );
    expect(vkLuaRes.status).toBe(200);
    expect(await vkLuaRes.json()).toEqual({ ok: true, op: 'valkey_lua', key: 'wc:vk:7', val: 'v_7' });

    const vkKvRes = await fetch(new Request('http://localhost/valkey/kv?key=wc:vk:7', { method: 'GET' }));
    expect(vkKvRes.status).toBe(200);
    expect(await vkKvRes.json()).toEqual({ ok: true, op: 'valkey_kv', key: 'wc:vk:7', val: 'v_7' });

    const compRes = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({
          account: 42,
          val: 'v_42',
          obj: 'o_42',
          session: 'wc:s_42',
        }),
      })
    );
    expect(compRes.status).toBe(200);
    expect(await compRes.json()).toEqual({
      ok: true,
      op: 'composite',
      id: 42,
      pg: 'v_42',
      s3_bytes: 4,
      vk: 'v_42',
    });
    expect(pgStore.get(42)).toBe('v_42');
    expect(new TextDecoder().decode(s3Store.get('o_42'))).toBe('v_42');
    expect(kvStore.get('wc:s_42')).toBe('v_42');
  });
});

describe('worker_cross harness fail-closed on missing clients', () => {
  test('composite_biz rejects with 503 and performs zero partial writes when s3Client is null', async () => {
    const { clients, calls, ensureBucket } = createMockClients({ pg: true, s3: false, valkey: true });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    const res = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({ account: 1, val: 'v_1', obj: 'o_1', session: 'wc:s_1' }),
      })
    );
    expect(res.status).toBe(503);
    const body = await res.json();
    expect(body.ok).toBe(false);
    expect(body.error).toContain('s3');
    expect(calls.sqlQueries.length).toBe(0);
    expect(calls.redisSend.length).toBe(0);
  });

  test('composite_biz rejects with 503 and performs zero partial writes when redis is null', async () => {
    const { clients, calls, ensureBucket } = createMockClients({ pg: true, s3: true, valkey: false });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    const res = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({ account: 1, val: 'v_1', obj: 'o_1', session: 'wc:s_1' }),
      })
    );
    expect(res.status).toBe(503);
    const body = await res.json();
    expect(body.ok).toBe(false);
    expect(body.error).toContain('valkey');
    expect(calls.sqlQueries.length).toBe(0);
    expect(calls.s3Put.length).toBe(0);
  });

  test('composite_biz rejects with 503 when sqlPool is null', async () => {
    const { clients, calls, ensureBucket } = createMockClients({ pg: false, s3: true, valkey: true });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    const res = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({ account: 1, val: 'v_1', obj: 'o_1', session: 'wc:s_1' }),
      })
    );
    expect(res.status).toBe(503);
    const body = await res.json();
    expect(body.ok).toBe(false);
    expect(body.error).toContain('pg');
    expect(calls.s3Put.length).toBe(0);
    expect(calls.redisSend.length).toBe(0);
  });

  test('single-protocol routes fail-closed when their backend client is null', async () => {
    const { clients, ensureBucket } = createMockClients({ pg: false, s3: false, valkey: false });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    for (const [method, url, payload] of [
      ['POST', 'http://localhost/init', undefined],
      ['POST', 'http://localhost/pg/point', JSON.stringify({ id: 1, val: 'a' })],
      ['GET', 'http://localhost/pg/point?id=1', undefined],
      ['PUT', 'http://localhost/s3/obj/k_1', 'abc'],
      ['GET', 'http://localhost/s3/obj/k_1', undefined],
      ['POST', 'http://localhost/valkey/lua', JSON.stringify({ key: 'k', val: 'v' })],
      ['GET', 'http://localhost/valkey/kv?key=k', undefined],
      ['POST', 'http://localhost/composite', JSON.stringify({ account: 1 })],
    ]) {
      const res = await fetch(new Request(url, { method, body: payload }));
      expect(res.status).toBe(503);
      const body = await res.json();
      expect(body.ok).toBe(false);
    }
  });

  test('single-backend Group C mode allows configured route while blocking unconfigured routes', async () => {
    const { clients, ensureBucket } = createMockClients({ pg: true, s3: false, valkey: false });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    const initRes = await fetch(new Request('http://localhost/init', { method: 'POST' }));
    expect(initRes.status).toBe(200);

    const pgRes = await fetch(
      new Request('http://localhost/pg/point', {
        method: 'POST',
        body: JSON.stringify({ id: 9, val: 'v_9' }),
      })
    );
    expect(pgRes.status).toBe(200);

    const s3Res = await fetch(new Request('http://localhost/s3/obj/k_9', { method: 'PUT', body: 'x' }));
    expect(s3Res.status).toBe(503);
    expect((await s3Res.json()).ok).toBe(false);

    const compRes = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({ account: 9 }),
      })
    );
    expect(compRes.status).toBe(503);
    expect((await compRes.json()).ok).toBe(false);
  });
});

describe('worker_cross harness fail-closed on backend errors', () => {
  test('returns 500 with ok=false when sql/s3/valkey operations throw', async () => {
    const { clients, ensureBucket } = createMockClients();
    clients.s3Client.file = () => ({
      async write() {
        throw new Error('s3 write ECONNREFUSED');
      },
      async exists() {
        throw new Error('s3 exists ECONNREFUSED');
      },
      async bytes() {
        throw new Error('s3 bytes ECONNREFUSED');
      },
    });
    const fetch = createHarnessHandler({ config: {}, clients, ensureBucket });

    const compRes = await fetch(
      new Request('http://localhost/composite', {
        method: 'POST',
        body: JSON.stringify({ account: 1, val: 'v_1' }),
      })
    );
    expect(compRes.status).toBe(500);
    const body = await compRes.json();
    expect(body.ok).toBe(false);
    expect(body.error).toContain('s3 write ECONNREFUSED');

    const getErrRes = await fetch(new Request('http://localhost/s3/obj/k_1', { method: 'GET' }));
    expect(getErrRes.status).toBe(500);
    const getErrBody = await getErrRes.json();
    expect(getErrBody.ok).toBe(false);
    expect(getErrBody.error).toContain('s3 bytes ECONNREFUSED');
  });

  test('ensureS3Bucket succeeds on 200/409 and throws on 500', async () => {
    let statusToReturn = 409;
    const mockS3 = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch() {
        return new Response(statusToReturn >= 500 ? 'boom' : '', { status: statusToReturn });
      },
    });
    serversToClose.push(mockS3);

    const baseCfg = {
      s3Endpoint: `http://127.0.0.1:${mockS3.port}`,
      s3Bucket: 'worker-cross',
      s3Region: 'us-east-1',
      s3AccessKey: 'ak',
      s3SecretKey: 'sk',
    };
    await ensureS3Bucket(baseCfg);

    statusToReturn = 500;
    await expect(ensureS3Bucket(baseCfg)).rejects.toThrow('CreateBucket worker-cross failed (500): boom');
  });
});

describe('worker_cross harness startup & CLI validation', () => {
  test('validateClientsForWorkloads rejects missing clients for selected workloads', () => {
    const missingS3 = createMockClients({ pg: true, s3: false, valkey: true }).clients;
    expect(() => validateClientsForWorkloads(['composite_biz'], missingS3)).toThrow(MissingClientError);
    expect(() => validateClientsForWorkloads(['pg_point_rw'], missingS3)).not.toThrow();

    const missingValkey = createMockClients({ pg: true, s3: true, valkey: false }).clients;
    expect(() => validateClientsForWorkloads(['composite_biz'], missingValkey)).toThrow(
      MissingClientError
    );
    expect(() => validateClientsForWorkloads(['valkey_kv_lua'], missingValkey)).toThrow(
      MissingClientError
    );

    const none = createMockClients({ pg: false, s3: false, valkey: false }).clients;
    expect(() => validateClientsForWorkloads([], none)).toThrow(MissingClientError);
  });

  test('connectClients fails immediately when configured PG or S3 endpoint is unreachable', async () => {
    const { clients } = createMockClients({ pg: true, s3: true, valkey: false });
    clients.sqlPool.unsafe = async () => {
      throw new Error('PG connect refused');
    };
    await expect(
      connectClients(
        { workloads: ['pg_point_rw'], s3Endpoint: 'http://127.0.0.1:1', s3Bucket: 'b' },
        clients
      )
    ).rejects.toThrow('PG connect refused');

    const s3Only = createMockClients({ pg: false, s3: true, valkey: false }).clients;
    await expect(
      connectClients(
        { workloads: ['s3_small_mid_rw'], s3Endpoint: 'http://127.0.0.1:1', s3Bucket: 'b' },
        s3Only
      )
    ).rejects.toThrow();
  });

  test('parseHarnessConfig parses workloads and fails on empty/unknown workload', () => {
    const cfg = parseHarnessConfig(['--workloads', 'pg_point_rw,composite_biz'], {});
    expect(cfg.workloads).toEqual(['pg_point_rw', 'composite_biz']);
    expect(() => parseHarnessConfig(['--workloads', 'unknown_wl'], {})).toThrow(
      "unknown workload 'unknown_wl'"
    );
    expect(() => parseHarnessConfig(['--workloads', ''], {})).toThrow(
      'workloads list must not be empty'
    );
  });

  test('CLI subprocess exits non-zero when required client is missing', () => {
    const res1 = Bun.spawnSync({
      cmd: [
        process.execPath,
        new URL('./harness.mjs', import.meta.url).pathname,
        '--pg-dsn',
        'postgres://u:p@127.0.0.1:5432/db',
        '--workloads',
        'composite_biz',
      ],
      env: { ...process.env, ANYDB_PG_DSN: '', ANYDB_S3_ENDPOINT: '', ANYDB_VALKEY_URL: '' },
      stderr: 'pipe',
      stdout: 'pipe',
    });
    expect(res1.exitCode).not.toBe(0);
    expect(res1.stderr.toString()).toContain('missing s3, valkey');

    const res2 = Bun.spawnSync({
      cmd: [process.execPath, new URL('./harness.mjs', import.meta.url).pathname],
      env: { ...process.env, ANYDB_PG_DSN: '', ANYDB_S3_ENDPOINT: '', ANYDB_VALKEY_URL: '' },
      stderr: 'pipe',
      stdout: 'pipe',
    });
    expect(res2.exitCode).not.toBe(0);
    expect(res2.stderr.toString()).toContain('no backend client configured');
  });
});
