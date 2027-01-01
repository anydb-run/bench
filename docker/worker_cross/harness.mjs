#!/usr/bin/env bun
// External TCP connection-pool HTTP harness for EV1_07 Groups B and C.
// Serves identical routes and JSON payloads as worker.js over pooled TCP connections.

import { parseArgs } from 'node:util';
import { RedisClient, S3Client, SQL } from 'bun';

const LUA_SET_GET =
  "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])";

const { values: opt } = parseArgs({
  options: {
    listen: { type: 'string', default: '127.0.0.1:18080' },
    'pg-dsn': { type: 'string' },
    's3-endpoint': { type: 'string' },
    's3-bucket': { type: 'string', default: 'worker-cross' },
    's3-access-key': { type: 'string' },
    's3-secret-key': { type: 'string' },
    'valkey-url': { type: 'string' },
  },
  strict: true,
});

const pgDsn = opt['pg-dsn'] || process.env.ANYDB_PG_DSN || '';
const s3Endpoint = opt['s3-endpoint'] || process.env.ANYDB_S3_ENDPOINT || '';
const s3AccessKey = opt['s3-access-key'] || process.env.ANYDB_S3_ACCESS_KEY || '';
const s3SecretKey = opt['s3-secret-key'] || process.env.ANYDB_S3_SECRET_KEY || '';
const valkeyUrl = opt['valkey-url'] || process.env.ANYDB_VALKEY_URL || '';

const isMysql = pgDsn.startsWith('mysql://') || pgDsn.startsWith('mariadb://');
const sqlPool = pgDsn ? new SQL({ url: pgDsn, max: 32 }) : null;
const s3Client = s3Endpoint
  ? new S3Client({
      endpoint: s3Endpoint,
      bucket: opt['s3-bucket'],
      accessKeyId: s3AccessKey,
      secretAccessKey: s3SecretKey,
    })
  : null;
const redis = valkeyUrl ? new RedisClient(valkeyUrl) : null;
if (redis) await redis.connect();

const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj), {
    status,
    headers: { 'content-type': 'application/json' },
  });

async function ensureSchema() {
  if (!sqlPool) return;
  if (isMysql) {
    await sqlPool.unsafe(
      'CREATE TABLE IF NOT EXISTS wc_point (id BIGINT PRIMARY KEY, val VARCHAR(255) NOT NULL)'
    );
  } else {
    await sqlPool.unsafe(
      'CREATE TABLE IF NOT EXISTS wc_point (id INT8 PRIMARY KEY, val TEXT NOT NULL)'
    );
  }
}

async function dbUpsert(id, val) {
  if (!sqlPool) return;
  if (isMysql) {
    await sqlPool`INSERT INTO wc_point (id, val) VALUES (${id}, ${val}) ON DUPLICATE KEY UPDATE val = VALUES(val)`;
  } else {
    await sqlPool`INSERT INTO wc_point (id, val) VALUES (${id}, ${val}) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`;
  }
}

async function dbSelect(id) {
  if (!sqlPool) return null;
  const rows = await sqlPool`SELECT val FROM wc_point WHERE id = ${id}`;
  return rows.length > 0 ? rows[0].val : null;
}

const [host, portStr] = opt.listen.split(':');
const port = Number(portStr || 18080);

const server = Bun.serve({
  hostname: host || '127.0.0.1',
  port,
  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;

    if (req.method === 'POST' && path === '/init') {
      await ensureSchema();
      return json({ ok: true, op: 'init' });
    }

    if (path === '/pg/point') {
      if (req.method === 'POST') {
        const body = await req.json();
        const id = Number(body.id ?? url.searchParams.get('id') ?? 0);
        const val = String(body.val ?? '');
        await dbUpsert(id, val);
        return json({ ok: true, op: 'pg_set', id, val });
      }
      if (req.method === 'GET') {
        const id = Number(url.searchParams.get('id') ?? 0);
        const val = await dbSelect(id);
        return json({ ok: true, op: 'pg_get', id, val });
      }
    }

    if (path.startsWith('/s3/obj/')) {
      const key = path.slice('/s3/obj/'.length);
      if (req.method === 'PUT') {
        const bytes = new Uint8Array(await req.arrayBuffer());
        if (s3Client) await s3Client.file(key).write(bytes);
        return json({ ok: true, op: 's3_put', key, bytes: bytes.byteLength });
      }
      if (req.method === 'GET') {
        if (!s3Client) return json({ ok: true, op: 's3_get', key, found: false, bytes: 0 });
        const file = s3Client.file(key);
        const found = await file.exists();
        const bytes = found ? (await file.bytes()).byteLength : 0;
        return json({ ok: true, op: 's3_get', key, found, bytes });
      }
    }

const valkeyKey = (raw) => {
  const s = String(raw ?? '');
  return s.startsWith('wc:') ? s : `wc:${s}`;
};

    if (req.method === 'POST' && path === '/valkey/lua') {
      const body = await req.json();
      const key = valkeyKey(body.key);
      const val = String(body.val ?? '');
      const res = redis ? await redis.send('EVAL', [LUA_SET_GET, '1', key, val]) : val;
      return json({ ok: true, op: 'valkey_lua', key, val: res });
    }

    if (req.method === 'GET' && path === '/valkey/kv') {
      const key = valkeyKey(url.searchParams.get('key'));
      const val = redis ? await redis.get(key) : null;
      return json({ ok: true, op: 'valkey_kv', key, val: val ?? null });
    }

    if (req.method === 'POST' && path === '/composite') {
      const body = await req.json();
      const id = Number(body.account ?? 0);
      const val = String(body.val ?? `v_${id}`);
      const objKey = String(body.obj ?? `o_${id}`);
      const vkKey = valkeyKey(body.session ?? `wc:s_${id}`);
      await dbUpsert(id, val);
      const payload = new TextEncoder().encode(val);
      if (s3Client) await s3Client.file(objKey).write(payload);
      const vk = redis ? await redis.send('EVAL', [LUA_SET_GET, '1', vkKey, val]) : val;
      return json({
        ok: true,
        op: 'composite',
        id,
        pg: val,
        s3_bytes: payload.byteLength,
        vk,
      });
    }

    return json({ ok: false, error: `unknown route ${req.method} ${path}` }, 404);
  },
});

console.log(`worker_cross harness listening on http://${server.hostname}:${server.port}`);
