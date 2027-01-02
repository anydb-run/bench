#!/usr/bin/env bun
// External TCP connection-pool HTTP harness for EV1_07 Groups B and C.
// Serves identical routes and JSON payloads as worker.js over pooled TCP connections.

import { createHash, createHmac } from 'node:crypto';
import { parseArgs } from 'node:util';
import { RedisClient, S3Client, SQL } from 'bun';

export const LUA_SET_GET =
  "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])";
const EMPTY_SHA256 =
  'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

export const WORKLOAD_REQUIRED_CLIENTS = Object.freeze({
  pg_point_rw: ['pg'],
  s3_small_mid_rw: ['s3'],
  valkey_kv_lua: ['valkey'],
  composite_biz: ['pg', 's3', 'valkey'],
});

export class MissingClientError extends Error {
  constructor(message) {
    super(message);
    this.name = 'MissingClientError';
    this.status = 503;
  }
}

export function parseWorkloads(raw) {
  if (raw === undefined || raw === null) return [];
  const trimmed = String(raw).trim();
  if (!trimmed) {
    throw new Error('workloads list must not be empty');
  }
  if (trimmed === 'all') return Object.keys(WORKLOAD_REQUIRED_CLIENTS);
  const out = [];
  for (const part of trimmed.split(',')) {
    const name = part.trim();
    if (!name || !Object.hasOwn(WORKLOAD_REQUIRED_CLIENTS, name)) {
      throw new Error(`unknown workload '${name}'`);
    }
    if (!out.includes(name)) out.push(name);
  }
  return out;
}

export function parseHarnessConfig(args = process.argv.slice(2), env = process.env) {
  const { values: opt } = parseArgs({
    args,
    options: {
      listen: { type: 'string', default: '127.0.0.1:18080' },
      'pg-dsn': { type: 'string' },
      's3-endpoint': { type: 'string' },
      's3-bucket': { type: 'string', default: 'worker-cross' },
      's3-region': { type: 'string' },
      's3-access-key': { type: 'string' },
      's3-secret-key': { type: 'string' },
      'valkey-url': { type: 'string' },
      workloads: { type: 'string' },
    },
    strict: true,
  });

  const pgDsn = opt['pg-dsn'] || env.ANYDB_PG_DSN || '';
  const s3Endpoint = opt['s3-endpoint'] || env.ANYDB_S3_ENDPOINT || '';
  const s3Bucket = opt['s3-bucket'];
  const s3Region =
    opt['s3-region'] || env.ANYDB_S3_REGION || env.AWS_REGION || 'us-east-1';
  const s3AccessKey = opt['s3-access-key'] || env.ANYDB_S3_ACCESS_KEY || '';
  const s3SecretKey = opt['s3-secret-key'] || env.ANYDB_S3_SECRET_KEY || '';
  const valkeyUrl = opt['valkey-url'] || env.ANYDB_VALKEY_URL || '';
  const workloadsRaw = opt.workloads ?? env.ANYDB_WORKLOADS;
  const workloads =
    workloadsRaw !== undefined && workloadsRaw !== ''
      ? parseWorkloads(workloadsRaw)
      : opt.workloads !== undefined
        ? parseWorkloads(opt.workloads)
        : [];

  return {
    listen: opt.listen,
    pgDsn,
    isMysql: pgDsn.startsWith('mysql://') || pgDsn.startsWith('mariadb://'),
    s3Endpoint,
    s3Bucket,
    s3Region,
    s3AccessKey,
    s3SecretKey,
    valkeyUrl,
    workloads,
  };
}

export function createClients(config) {
  const sqlPool = config.pgDsn ? new SQL({ url: config.pgDsn, max: 32 }) : null;
  const s3Client = config.s3Endpoint
    ? new S3Client({
        endpoint: config.s3Endpoint,
        bucket: config.s3Bucket,
        region: config.s3Region,
        accessKeyId: config.s3AccessKey,
        secretAccessKey: config.s3SecretKey,
      })
    : null;
  const redis = config.valkeyUrl ? new RedisClient(config.valkeyUrl) : null;
  return { sqlPool, s3Client, redis };
}

export function requireWorkloadClients(workload, clients) {
  const required = WORKLOAD_REQUIRED_CLIENTS[workload];
  if (!required) {
    throw new Error(`unknown workload '${workload}'`);
  }
  const missing = [];
  for (const dep of required) {
    if (dep === 'pg' && !clients.sqlPool) missing.push('pg');
    if (dep === 's3' && !clients.s3Client) missing.push('s3');
    if (dep === 'valkey' && !clients.redis) missing.push('valkey');
  }
  if (missing.length > 0) {
    throw new MissingClientError(
      `workload '${workload}' requires initialized client(s): missing ${missing.join(', ')}`
    );
  }
}

export function validateClientsForWorkloads(workloads, clients) {
  if (!clients.sqlPool && !clients.s3Client && !clients.redis) {
    throw new MissingClientError(
      'no backend client configured: provide --pg-dsn, --s3-endpoint, or --valkey-url'
    );
  }
  for (const workload of workloads) {
    requireWorkloadClients(workload, clients);
  }
}

export const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj), {
    status,
    headers: { 'content-type': 'application/json' },
  });

export const valkeyKey = (raw) => {
  const s = String(raw ?? '');
  return s.startsWith('wc:') ? s : `wc:${s}`;
};

export function isS3NotFoundError(err) {
  if (!err || typeof err !== 'object') return false;
  const code = String(err.code ?? '');
  const status = err.status ?? err.statusCode;
  return (
    status === 404 ||
    code === 'NoSuchKey' ||
    code === 'ERR_S3_MISSING_KEY' ||
    code === 'NotFound' ||
    (err.name === 'S3Error' && /does not exist|not found/i.test(String(err.message ?? '')))
  );
}

const sha256Hex = (data) => createHash('sha256').update(data).digest('hex');
const hmac = (key, data) => createHmac('sha256', key).update(data).digest();

export function buildCreateBucketHeaders(target, config) {
  const headers = {
    host: target.host,
    'x-amz-content-sha256': EMPTY_SHA256,
  };
  if (!config.s3AccessKey || !config.s3SecretKey) return headers;
  const amzDate = new Date().toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = amzDate.slice(0, 8);
  headers['x-amz-date'] = amzDate;
  const signedHeaders = 'host;x-amz-content-sha256;x-amz-date';
  const canonicalHeaders =
    `host:${target.host}\n` +
    `x-amz-content-sha256:${EMPTY_SHA256}\n` +
    `x-amz-date:${amzDate}\n`;
  const canonicalRequest = [
    'PUT',
    target.pathname,
    '',
    canonicalHeaders,
    signedHeaders,
    EMPTY_SHA256,
  ].join('\n');
  const scope = `${dateStamp}/${config.s3Region}/s3/aws4_request`;
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    scope,
    sha256Hex(canonicalRequest),
  ].join('\n');
  const kDate = hmac(`AWS4${config.s3SecretKey}`, dateStamp);
  const kRegion = hmac(kDate, config.s3Region);
  const kService = hmac(kRegion, 's3');
  const kSigning = hmac(kService, 'aws4_request');
  const signature = createHmac('sha256', kSigning).update(stringToSign).digest('hex');
  headers.authorization =
    `AWS4-HMAC-SHA256 Credential=${config.s3AccessKey}/${scope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return headers;
}

export async function ensureS3Bucket(config) {
  if (!config.s3Endpoint) {
    throw new MissingClientError('s3 client is not configured');
  }
  const base = config.s3Endpoint.replace(/\/+$/, '');
  const target = new URL(`${base}/${encodeURIComponent(config.s3Bucket)}`);
  const res = await fetch(target, {
    method: 'PUT',
    headers: buildCreateBucketHeaders(target, config),
  });
  if (res.status === 409 || (res.status >= 200 && res.status < 300)) {
    await res.arrayBuffer();
    return;
  }
  const text = await res.text();
  throw new Error(`CreateBucket ${config.s3Bucket} failed (${res.status}): ${text}`);
}

export function createHarnessHandler({
  config = {},
  clients,
  ensureBucket = () => ensureS3Bucket(config),
}) {
  const workloads = config.workloads ?? [];
  const isMysql = Boolean(config.isMysql);

  async function ensurePgSchema() {
    requireWorkloadClients('pg_point_rw', clients);
    if (isMysql) {
      await clients.sqlPool.unsafe(
        'CREATE TABLE IF NOT EXISTS wc_point (id BIGINT PRIMARY KEY, val VARCHAR(255) NOT NULL)'
      );
    } else {
      await clients.sqlPool.unsafe(
        'CREATE TABLE IF NOT EXISTS wc_point (id INT8 PRIMARY KEY, val TEXT NOT NULL)'
      );
    }
  }

  async function dbUpsert(id, val) {
    requireWorkloadClients('pg_point_rw', clients);
    if (isMysql) {
      await clients.sqlPool`INSERT INTO wc_point (id, val) VALUES (${id}, ${val}) ON DUPLICATE KEY UPDATE val = VALUES(val)`;
    } else {
      await clients.sqlPool`INSERT INTO wc_point (id, val) VALUES (${id}, ${val}) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`;
    }
  }

  async function dbSelect(id) {
    requireWorkloadClients('pg_point_rw', clients);
    const rows = await clients.sqlPool`SELECT val FROM wc_point WHERE id = ${id}`;
    return rows.length > 0 ? rows[0].val : null;
  }

  return async function fetch(req) {
    try {
      const url = new URL(req.url);
      const path = url.pathname;

      if (req.method === 'POST' && path === '/init') {
        validateClientsForWorkloads(workloads, clients);
        if (clients.s3Client) await ensureBucket();
        if (clients.sqlPool) await ensurePgSchema();
        if (clients.redis) await clients.redis.send('PING', []);
        return json({ ok: true, op: 'init' });
      }

      if (path === '/pg/point') {
        if (req.method === 'POST') {
          requireWorkloadClients('pg_point_rw', clients);
          const body = await req.json();
          const id = Number(body.id ?? url.searchParams.get('id') ?? 0);
          const val = String(body.val ?? '');
          await dbUpsert(id, val);
          return json({ ok: true, op: 'pg_set', id, val });
        }
        if (req.method === 'GET') {
          requireWorkloadClients('pg_point_rw', clients);
          const id = Number(url.searchParams.get('id') ?? 0);
          const val = await dbSelect(id);
          return json({ ok: true, op: 'pg_get', id, val });
        }
      }

      if (path.startsWith('/s3/obj/')) {
        const key = path.slice('/s3/obj/'.length);
        if (req.method === 'PUT') {
          requireWorkloadClients('s3_small_mid_rw', clients);
          const bytes = new Uint8Array(await req.arrayBuffer());
          await clients.s3Client.file(key).write(bytes);
          return json({ ok: true, op: 's3_put', key, bytes: bytes.byteLength });
        }
        if (req.method === 'GET') {
          requireWorkloadClients('s3_small_mid_rw', clients);
          const file = clients.s3Client.file(key);
          try {
            const data = await file.bytes();
            return json({ ok: true, op: 's3_get', key, found: true, bytes: data.byteLength });
          } catch (err) {
            if (isS3NotFoundError(err)) {
              return json({ ok: true, op: 's3_get', key, found: false, bytes: 0 });
            }
            throw err;
          }
        }
      }

      if (req.method === 'POST' && path === '/valkey/lua') {
        requireWorkloadClients('valkey_kv_lua', clients);
        const body = await req.json();
        const key = valkeyKey(body.key);
        const val = String(body.val ?? '');
        const res = await clients.redis.send('EVAL', [LUA_SET_GET, '1', key, val]);
        return json({ ok: true, op: 'valkey_lua', key, val: res });
      }

      if (req.method === 'GET' && path === '/valkey/kv') {
        requireWorkloadClients('valkey_kv_lua', clients);
        const key = valkeyKey(url.searchParams.get('key'));
        const val = await clients.redis.get(key);
        return json({ ok: true, op: 'valkey_kv', key, val: val ?? null });
      }

      if (req.method === 'POST' && path === '/composite') {
        requireWorkloadClients('composite_biz', clients);
        const body = await req.json();
        const id = Number(body.account ?? 0);
        const val = String(body.val ?? `v_${id}`);
        const objKey = String(body.obj ?? `o_${id}`);
        const vkKey = valkeyKey(body.session ?? `wc:s_${id}`);
        await dbUpsert(id, val);
        const payload = new TextEncoder().encode(val);
        await clients.s3Client.file(objKey).write(payload);
        const vk = await clients.redis.send('EVAL', [LUA_SET_GET, '1', vkKey, val]);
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
    } catch (err) {
      const status = err instanceof MissingClientError ? err.status : 500;
      const message = err instanceof Error ? err.message : String(err);
      return json({ ok: false, error: message }, status);
    }
  };
}

export async function connectClients(config, clients) {
  validateClientsForWorkloads(config.workloads, clients);
  if (clients.sqlPool) {
    await clients.sqlPool.unsafe('SELECT 1');
  }
  if (clients.s3Client) {
    await ensureS3Bucket(config);
  }
  if (clients.redis) {
    await clients.redis.connect();
  }
}

export async function startHarness(args = process.argv.slice(2), env = process.env) {
  const config = parseHarnessConfig(args, env);
  const clients = createClients(config);
  await connectClients(config, clients);
  const [host, portStr] = config.listen.split(':');
  const port = portStr !== undefined && portStr !== '' ? Number(portStr) : 18080;
  const server = Bun.serve({
    hostname: host || '127.0.0.1',
    port,
    fetch: createHarnessHandler({ config, clients }),
  });
  return { config, clients, server };
}

if (import.meta.main) {
  const { server } = await startHarness();
  console.log(`worker_cross harness listening on http://${server.hostname}:${server.port}`);
}
