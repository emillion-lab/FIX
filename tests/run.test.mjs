import test from 'node:test'; import assert from 'node:assert/strict'; import fs from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import w, { TERMS, cleanup } from '../worker/src/index.js';
const O = 'https://emillion-lab.github.io', DAY = 86400000;
function mk(over = {}) {
  const d = new DatabaseSync(':memory:'); d.exec(fs.readFileSync(new URL('../worker/schema.sql', import.meta.url), 'utf8'));
  const p = (q, a = []) => ({ bind: (...x) => p(q, x.map(v => v instanceof ArrayBuffer ? new Uint8Array(v) : v)),
    first: async () => d.prepare(q).get(...a) ?? null, all: async () => ({ results: d.prepare(q).all(...a) }), run: async () => d.prepare(q).run(...a) });
  const o = new Map(), BUCKET = { o, put: async (k, b) => { const u = new Uint8Array(await new Response(b).arrayBuffer()); o.set(k, u); return { size: u.length }; },
    get: async (k, { range: g }) => o.has(k) ? { arrayBuffer: async () => o.get(k).slice(g.offset, g.offset + g.length).buffer } : null, delete: async k => { o.delete(k); }, mp: new Map(),
    createMultipartUpload: async k => { BUCKET.mp.set('u' + k, {}); return { uploadId: 'u' + k, abort: async () => BUCKET.mp.delete('u' + k) }; },
    resumeMultipartUpload: (k, u) => ({ abort: async () => { BUCKET.mp.delete(u); },
      uploadPart: async (i, b) => { BUCKET.mp.get(u)[i] = new Uint8Array(await new Response(b).arrayBuffer()); return { partNumber: i, etag: 'e' + i }; },
      complete: async ps => { const x = new Uint8Array(Buffer.concat(ps.map(q => { assert.equal(q.etag, 'e' + q.partNumber); return BUCKET.mp.get(u)[q.partNumber]; }))); o.set(k, x); BUCKET.mp.delete(u); return { size: x.length }; } }) };
  return { d, BUCKET, DB: { prepare: q => p(q), batch: async s => { for (const x of s) await x.run(); } }, AI: { run: async () => ({ response: 'липсва скоба' }) },
    MODEL: 'm', ALLOWED_ORIGINS: O, PART_BYTES: '52428800', MAX_FILE_BYTES: '500000000', D1_FILE_BYTES: '5000000', MAX_D1_BYTES: '400000000', MAX_R2_BYTES: '4000000000', MAX_PER_IP_DAY: '3', MAX_PER_DAY: '30', DIAG_PER_RUN: '2', ...over };
}
const up = async (env, body, m = {}, origin = O) => { const r = await w.fetch(new Request('https://x/api/upload', { method: 'POST', body,
  headers: { Origin: origin, 'Content-Length': String(typeof body === 'string' ? Buffer.byteLength(body) : body.length), 'X-Meta': encodeURIComponent(JSON.stringify({ name: 'данни.json', email: 'a@b.bg', terms: TERMS, ...m })) } }), env); return [r.status, await r.json()]; };
const n = (e, t) => e.d.prepare(`SELECT COUNT(*) c FROM ${t}`).get().c;
test('качване на парчета, байт по байт', async () => { const e = mk(); const b = new Uint8Array(2500000).map((_, i) => i % 251);
  const [s, j] = await up(e, b); assert.equal(s, 200); const c = e.d.prepare('SELECT data FROM chunks WHERE file_id=? ORDER BY n').all(j.id);
  assert.equal(c.length, 3); assert.deepEqual(Buffer.concat(c.map(x => x.data)), Buffer.from(b)); assert.equal(e.d.prepare('SELECT archive a FROM files').get().a, 0); });
test('откази', async () => { const e = mk({ PART_BYTES: '10', MAX_PER_IP_DAY: '99' });
  assert.equal((await up(e, 'x', { email: 'лошо' }))[0], 400); assert.equal((await up(e, 'x', { terms: '' }))[0], 400);
  assert.equal((await up(e, ''))[0], 400); assert.equal((await up(e, 'x'.repeat(11)))[0], 413); assert.equal((await up(e, 'x', {}, 'https://evil.example'))[0], 403); assert.equal(n(e, 'files'), 0); });
test('лимит на адрес и общо място', async () => { const e = mk(); for (let i = 0; i < 3; i++) assert.equal((await up(e, 'x'))[0], 200); assert.equal((await up(e, 'x'))[0], 429);
  assert.equal((await up(mk({ MAX_D1_BYTES: '1' }), 'xx'))[0], 507); });
test('изтриване само с верен код', async () => { const e = mk(); const [, j] = await up(e, '{');
  const del = code => w.fetch(new Request('https://x/api/delete', { method: 'POST', headers: { Origin: O }, body: JSON.stringify({ id: j.id, code }) }), e);
  assert.equal((await del('x')).status, 404); assert.equal(n(e, 'files'), 1); assert.equal((await del(j.code)).status, 200); assert.equal(n(e, 'files') + n(e, 'chunks'), 0); });
test('диагноза', async () => { const e = mk(); await up(e, '{"a":1'); await up(e, new Uint8Array([80, 75, 3, 4, 0, 0])); await w.scheduled({}, e);
  const r = e.d.prepare('SELECT diag FROM files').all().map(x => x.diag).join('|'); assert.match(r, /JSON\.parse/); assert.match(r, /липсва скоба/); assert.match(r, /504b0304/); });
test('паднал модел: 3 опита и стоп', async () => { let c = 0; const e = mk({ AI: { run: async () => { c++; throw new Error('x'); } } }); await up(e, 'a,b'); for (let i = 0; i < 5; i++) await w.scheduled({}, e); assert.equal(c, 3); });
test('срокове', async () => { const e = mk({ MAX_PER_IP_DAY: '9' }); const now = Date.now(); await up(e, 'x'); await up(e, 'x', { archive: true });
  await cleanup(e, now + 29 * DAY); assert.equal(n(e, 'files'), 2); await cleanup(e, now + 31 * DAY); const r = e.d.prepare('SELECT * FROM files').all();
  assert.equal(r.length, 1); assert.equal(r[0].archive, 1); assert.equal(r[0].email, null); await cleanup(e, now + 731 * DAY); assert.equal(n(e, 'files') + n(e, 'chunks'), 0);
  const e2 = mk(); await up(e2, 'x'); e2.d.exec(`UPDATE files SET delivered_at=${now}`); await cleanup(e2, now + 6 * DAY); assert.equal(n(e2, 'files'), 1); await cleanup(e2, now + 8 * DAY); assert.equal(n(e2, 'files'), 0); });
test('голям файл: R2, диагноза, четене на парчета, триене', async () => { const e = mk(); const b = new Uint8Array(23500000).map((_, i) => 32 + i % 90);
  const [s, j] = await up(e, b, { lang: 'en' }); assert.equal(s, 200); assert.equal(n(e, 'chunks'), 0); assert.equal(e.BUCKET.o.get(j.id).length, b.length);
  await w.scheduled({}, e); const f = e.d.prepare('SELECT * FROM files').get(); assert.match(f.diag, /липсва скоба/); assert.equal(f.lang, 'en'); assert.equal(n(e, 'chunks'), 0);
  e.d.exec('UPDATE files SET want=1'); await w.scheduled({}, e); assert.equal(n(e, 'chunks'), 20); await w.scheduled({}, e);
  assert.equal(e.d.prepare('SELECT want w FROM files').get().w, 2);
  assert.deepEqual(Buffer.concat(e.d.prepare('SELECT data FROM chunks ORDER BY n').all().map(x => x.data)), Buffer.from(b));
  e.d.exec('UPDATE files SET want=0'); await w.scheduled({}, e); assert.equal(n(e, 'chunks'), 0);
  await cleanup(e, Date.now() + 31 * DAY); assert.equal(e.BUCKET.o.size + n(e, 'files'), 0); });
test('над една част и пълен R2 се отказват', async () => { const e = mk({ MAX_R2_BYTES: '1' });
  assert.deepEqual(await up(e, new Uint8Array(52428801)), [413, { ok: false, error: 'too_big' }]); assert.equal((await up(e, new Uint8Array(6000000)))[0], 507); assert.equal(e.BUCKET.o.size, 0); });
test('на части: сглобяване, откази, изоставено качване', async () => { const e = mk({ PART_BYTES: '6000000', MAX_FILE_BYTES: '20000000', MAX_PER_IP_DAY: '9' });
  const b = new Uint8Array(13000001).map((_, i) => i % 249), J = (p, o) => call(e, p, JSON.stringify(o));
  const meta = { name: 'g.csv', email: 'a@b.bg', terms: TERMS, size: b.length };
  assert.equal((await J('start', { ...meta, size: 20000001 }))[0], 413); assert.equal((await J('start', { ...meta, size: 5 }))[0], 400);
  const [s, j] = await J('start', meta); assert.equal(s, 200); assert.equal(j.part, 6000000);
  const P = (n, d, code = j.code) => call(e, `part?id=${j.id}&n=${n}`, d, { 'X-Code': code });
  assert.equal((await P(1, b.slice(0, 6e6), 'x'))[0], 404); assert.equal((await P(1, b.slice(0, 5)))[0], 400); assert.equal((await P(4, b.slice(0, 5)))[0], 400);
  assert.equal((await P(3, b.slice(12e6)))[0], 200); assert.equal((await P(1, b.slice(0, 6e6)))[0], 200);
  assert.equal((await J('finish', j))[0], 400); await w.scheduled({}, e); assert.equal(e.d.prepare('SELECT diag_tries t FROM files').get().t, 0);
  assert.equal((await P(2, b.slice(6e6, 12e6)))[0], 200); assert.equal((await J('finish', j))[0], 200);
  assert.deepEqual(Buffer.from(e.BUCKET.o.get(j.id)), Buffer.from(b)); assert.equal(n(e, 'parts'), 0); assert.equal((await P(1, b.slice(0, 6e6)))[0], 404);
  await J('start', meta); await cleanup(e, Date.now() + 2 * DAY); assert.equal(n(e, 'files'), 1); assert.equal(e.BUCKET.mp.size, 0); });
async function call(e, p, body, h = {}) { const r = await w.fetch(new Request('https://x/api/' + p, { method: 'POST', body, headers: { Origin: O, 'Content-Length': String(body.length), ...h } }), e); return [r.status, await r.json()]; }
