// In-process ESM Worker for EV1_07 (`worker_cross` Group A).
// Invokes env.DB (SQL), env.BUCKET (Object), and env.VALKEY (Valkey) with zero loopback TCP.

const LUA_SET_GET =
  "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])";

const json = (obj, status = 200) =>
  new Response(JSON.stringify(obj), {
    status,
    headers: { 'content-type': 'application/json' },
  });

async function ensureSchema(env) {
  await env.DB.prepare(
    'CREATE TABLE IF NOT EXISTS wc_point (id INT8 PRIMARY KEY, val TEXT NOT NULL)'
  ).run();
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const path = url.pathname;

    if (req.method === 'POST' && path === '/init') {
      await ensureSchema(env);
      return json({ ok: true, op: 'init' });
    }

    if (path === '/pg/point') {
      if (req.method === 'POST') {
        const body = await req.json();
        const id = Number(body.id ?? url.searchParams.get('id') ?? 0);
        const val = String(body.val ?? '');
        await env.DB.prepare(
          'INSERT INTO wc_point (id, val) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val'
        )
          .bind(id, val)
          .run();
        return json({ ok: true, op: 'pg_set', id, val });
      }
      if (req.method === 'GET') {
        const id = Number(url.searchParams.get('id') ?? 0);
        const row = await env.DB.prepare('SELECT val FROM wc_point WHERE id = $1')
          .bind(id)
          .first();
        return json({ ok: true, op: 'pg_get', id, val: row ? row.val : null });
      }
    }

    if (path.startsWith('/s3/obj/')) {
      const key = path.slice('/s3/obj/'.length);
      if (req.method === 'PUT') {
        const bytes = new Uint8Array(await req.arrayBuffer());
        await env.BUCKET.put(key, bytes);
        return json({ ok: true, op: 's3_put', key, bytes: bytes.byteLength });
      }
      if (req.method === 'GET') {
        const obj = await env.BUCKET.get(key);
        const bytes = obj ? (await obj.arrayBuffer()).byteLength : 0;
        return json({ ok: true, op: 's3_get', key, found: Boolean(obj), bytes });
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
      const res = await env.VALKEY.eval(LUA_SET_GET, [key], [val]);
      return json({ ok: true, op: 'valkey_lua', key, val: res });
    }

    if (req.method === 'GET' && path === '/valkey/kv') {
      const key = valkeyKey(url.searchParams.get('key'));
      const val = await env.VALKEY.get(key);
      return json({ ok: true, op: 'valkey_kv', key, val: val ?? null });
    }

    if (req.method === 'POST' && path === '/composite') {
      const body = await req.json();
      const id = Number(body.account ?? 0);
      const val = String(body.val ?? `v_${id}`);
      const objKey = String(body.obj ?? `o_${id}`);
      const vkKey = valkeyKey(body.session ?? `wc:s_${id}`);
      await env.DB.prepare(
        'INSERT INTO wc_point (id, val) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val'
      )
        .bind(id, val)
        .run();
      const payload = new TextEncoder().encode(val);
      await env.BUCKET.put(objKey, payload);
      const vk = await env.VALKEY.eval(LUA_SET_GET, [vkKey], [val]);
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
};
