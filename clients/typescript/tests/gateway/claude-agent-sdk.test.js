// Leader0SessionStore, a Claude Agent SDK session store, against the fake door: no Claude Agent
// SDK needed here. The SDK's own conformance suite runs against a real gateway
// (crates/acceptance-agents/features/clients.feature). The Python SDK's store has the same tests.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import fc from 'fast-check';
import { Leader0SessionStore, fold } from '../../gateway/claude-agent-sdk.js';
import { Leader0 } from '../../gateway/index.js';
import { fake } from './fake.js';

const INDEX = 'acme/claude/proj';
const MAIN = { projectKey: 'proj', sessionId: 's1' };
const SUB = { ...MAIN, subpath: 'subagents/agent-1' };
const entry = (i, more = {}) => ({ type: 'user', uuid: `u-${i}`, n: i, ...more });
const stored = (s, stream) => (s.durable.get(stream)?.messages ?? []).map((m) => JSON.parse(m));
const ids = async (store, project = 'proj') => (await store.listSessions(project)).map((x) => x.sessionId).sort();

async function door(t, retries = 0) {
  const s = await fake({ pageSize: 2 });
  t.after(() => s.close());
  return [s, new Leader0({ url: s.url, key: 'good', retries, backoffMs: 1 })];
}

test('a session and its subagent come back from another process', async (t) => {
  // Why: the store is where a session is resumed from once its machine is gone: a new store
  // (another process) reads every entry in order, a page at a time, and names the session and
  // its subagents' transcripts.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await a.append(MAIN, [entry(0), entry(1)]);
  await a.append(MAIN, [entry(2)]);
  await a.append(SUB, [entry(3)]);
  await a.append(MAIN, []);
  assert.equal(stored(s, INDEX).length, 3);
  const b = new Leader0SessionStore(c);
  assert.deepEqual(await b.load(MAIN), [entry(0), entry(1), entry(2)]);
  assert.deepEqual(await b.load(SUB), [entry(3)]);
  assert.deepEqual(await ids(b), ['s1']);
  assert.deepEqual(await b.listSubkeys(MAIN), ['subagents/agent-1']);
  assert.equal(await b.load({ ...MAIN, sessionId: 's2' }), null);
  assert.deepEqual(await ids(b, 'other'), []);
});

test('appends not waited for are stored in their order', async (t) => {
  // Why: the SDK's contract is the order of the calls, and two requests at once would take one
  // sequence number.
  const [, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await Promise.all([0, 1, 2, 3].map((i) => a.append(MAIN, [entry(i)])));
  assert.deepEqual(await a.load(MAIN), [0, 1, 2, 3].map((i) => entry(i)));
});

test('a batch given again after a lost answer is stored once', async (t) => {
  // Why: the SDK gives a batch again when append rejected, and the first may be stored: its
  // entries, those with no uuid too, are stored once, and the index counts it once.
  for (const fault of ['503-stored', 'reset-stored', '503']) {
    for (const lost of [0, 1]) { // (the index record's answer, or the entries')
      const [s, c] = await door(t);
      const [a, batch] = [new Leader0SessionStore(c), [entry(0), { type: 'last-prompt', lastPrompt: 'hi' }]];
      await a.append(MAIN, [entry(9)]);
      s.faults = [...Array(lost).fill(undefined), fault];
      // (a connection that was reset is the client's to try again, where the platform says so)
      if (fault === 'reset-stored') await a.append(MAIN, batch).catch(() => a.append(MAIN, batch));
      else {
        await assert.rejects(a.append(MAIN, batch));
        await a.append(MAIN, batch);
      }
      assert.deepEqual(stored(s, `${INDEX}/s1`), [entry(9), ...batch], `${fault} ${lost}`);
      assert.equal(stored(s, INDEX).length, 2, `${fault} ${lost}`);
    }
  }
});

test('a batch the SDK dropped is stored before the next one', async (t) => {
  // Why: after its third failure the SDK drops a batch and goes on. One whose outcome is not
  // known is settled first, so the transcript has no hole and stays in order.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await a.append(MAIN, [entry(0)]);
  s.faults = ['503-stored', '503', '503'];
  for (let i = 0; i < 3; i++) await assert.rejects(a.append(MAIN, [entry(1)]), { status: 503 });
  await a.append(MAIN, [entry(2)]);
  assert.deepEqual(await a.load(MAIN), [entry(0), entry(1), entry(2)]);
  assert.equal(stored(s, INDEX).length, 3);
});

test('the same entries twice are two batches, and an uuid is loaded once', async (t) => {
  // Why: the SDK's contract: an entry with no uuid is always kept (a title set again), one
  // whose uuid was stored before (a transcript imported twice) is a duplicate.
  const [, c] = await door(t);
  const [a, title] = [new Leader0SessionStore(c), { type: 'custom-title', customTitle: 'a' }];
  for (let i = 0; i < 2; i++) await a.append(MAIN, [title, entry(0)]);
  assert.deepEqual(await a.load(MAIN), [title, entry(0), title]);
});

test('a refused batch does not stop the ones after it', async (t) => {
  // Why: a batch the door refuses for good (400) is refused each time it is sent: kept as the
  // one to settle first, it would refuse every batch after it.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  for (const [i, status] of [400, 409, 413].entries()) {
    s.faults = [undefined, `${status}`, `${status}`];
    await assert.rejects(a.append(MAIN, [entry(-1)]), { status });
    await a.append(MAIN, [entry(i)]);
  }
  assert.deepEqual(await a.load(MAIN), [0, 1, 2].map((i) => entry(i)));
});

test('a delete drops what was given before it', async (t) => {
  // Why: a batch the SDK dropped waits for the next append. Of a transcript the index does not
  // name yet, a delete of its session missed it: an entry deleted came back.
  const [s, c] = await door(t);
  for (const named of [false, true]) {
    const a = new Leader0SessionStore(c);
    if (named) await a.append(SUB, [entry(0)]);
    s.faults = ['503', '503', '503'];
    for (let i = 0; i < 3; i++) await assert.rejects(a.append(SUB, [entry(1)]), { status: 503 });
    await a.delete(MAIN);
    await a.append(SUB, [entry(2)]);
    assert.deepEqual(await a.load(SUB), [entry(2)]);
    await a.delete(MAIN);
  }
});

test('the latest session listed holds something', async (t) => {
  // Why: the SDK's `continue` takes the newest session of the list, and starts a new one if it is
  // empty: a session whose process died between its index record and its entries, or one half
  // deleted, hid the conversation before it.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await a.append({ ...MAIN, sessionId: 'old' }, [entry(0)]);
  await a.append({ ...MAIN, sessionId: 'latest' }, [entry(1)]);
  for (const sessionId of ['cut', 'cut-too']) {
    s.faults = [undefined, '503'];
    await assert.rejects(a.append({ ...MAIN, sessionId }, [entry(2)]), { status: 503 });
  }
  assert.deepEqual(await ids(a), ['latest', 'old']);
});

test('three tries of an append end within the minute the SDK gives one', async (t) => {
  // Why: the SDK tries a batch three times, and holds the turn's result until then: a gateway that
  // does not answer held it for each try's time.
  const [, c] = await door(t);
  const times = t.mock.method(AbortSignal, 'timeout');
  await new Leader0SessionStore(c).append(MAIN, [entry(0)]);
  assert.ok(Math.min(...times.mock.calls.map((x) => x.arguments[0])) * 3 < 60_000);
});

test('a number that may be stored is not used again for another batch', async (t) => {
  // Why: a send whose answer was lost, refused when it is sent again, is dropped. Its number
  // kept, the next batch goes under it, and it and every one after are refused (409, stored with
  // other bytes) until the process restarts.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await a.append(MAIN, [entry(0)]);
  s.faults = [undefined, '503-stored', '400', '400', '400'];
  for (let i = 0; i < 3; i++) await assert.rejects(a.append(MAIN, [entry(1)]));
  for (const i of [2, 3]) await a.append(MAIN, [entry(i)]);
  assert.deepEqual(await a.load(MAIN), [0, 1, 2, 3].map((i) => entry(i)));
});

test('a key refused for a moment makes no hole and no duplicate', async (t) => {
  // Why: a 401 (a key the gateway cannot check just now) says nothing of the batch. Dropped then,
  // a batch yet to be settled is a hole, and one half stored is stored again.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  s.faults = ['503', '503', '503', '401'];
  for (let i = 0; i < 3; i++) await assert.rejects(a.append(MAIN, [entry(1)]), { status: 503 });
  await assert.rejects(a.append(MAIN, [entry(2)]), { status: 401 });
  await a.append(MAIN, [entry(2)]);
  assert.deepEqual(await a.load(MAIN), [entry(1), entry(2)]);
  await a.append(SUB, [entry(0)]);
  const many = Array.from({ length: 1500 }, (_, n) => ({ type: 'x', n })); // (two requests, the second refused)
  s.faults = [undefined, undefined, '401'];
  await assert.rejects(a.append(SUB, many), { status: 401 });
  await a.append(SUB, many);
  assert.deepEqual(await a.load(SUB), [entry(0), ...many]);
});

test("a session deleted and written by another process takes the first one's batches", async (t) => {
  // Why: the stream is there again and does not know the first process's producer: its batches
  // are refused (400) until it restarts.
  const [, c] = await door(t);
  const [a, b] = [new Leader0SessionStore(c), new Leader0SessionStore(c)];
  await a.append(MAIN, [entry(0)]);
  await a.append(MAIN, [entry(1)]);
  await b.delete(MAIN);
  await b.append(MAIN, [entry(2)]);
  await a.append(MAIN, [entry(3)]);
  assert.deepEqual(await a.load(MAIN), [entry(2), entry(3)]);
});

test('a load of a door that does not answer ends', async (t) => {
  // Why: the SDK gives up on a load and cannot cancel it: tried for as long as the client does
  // (minutes), it keeps the process alive.
  const [s, c] = await door(t, 50);
  s.mute = true;
  await assert.rejects(new Leader0SessionStore(c, { appendMs: 50 }).load(MAIN), { name: 'TimeoutError' });
});

test('a door that does not answer ends an append, and the next goes on', async (t) => {
  // Why: the SDK gives an append 60 s and drops the batch, and one still being tried would hold
  // every later one behind it: the append ends by itself before that.
  const [s, c] = await door(t, 50);
  const a = new Leader0SessionStore(c, { appendMs: 500 });
  s.faults = ['mute'];
  await assert.rejects(a.append(MAIN, [entry(0)]), { name: 'TimeoutError' });
  await a.append(MAIN, [entry(1)]);
  assert.deepEqual(await a.load(MAIN), [entry(0), entry(1)]);
});

test('a delete takes the subagents and can be asked again', async (t) => {
  // Why: a deleted session is gone whole. A delete cut between its streams is asked again, and
  // still finds what is left: the index says "deleted" last.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  await a.delete(MAIN); // (never written: nothing to do)
  assert.equal(s.durable.size, 0);
  for (const key of [MAIN, SUB, { ...MAIN, subpath: 'subagents/agent-2' }, { ...MAIN, sessionId: 's2' }]) await a.append(key, [entry(0)]);
  await a.delete({ ...MAIN, subpath: 'subagents/agent-2' });
  assert.deepEqual(await a.listSubkeys(MAIN), ['subagents/agent-1']);
  s.faults = [undefined, '503'];
  await assert.rejects(a.delete(MAIN), { status: 503 });
  const b = new Leader0SessionStore(c);
  assert.deepEqual(await ids(b), ['s1', 's2']);
  await b.delete(MAIN);
  assert.deepEqual(await ids(b), ['s2']);
  assert.deepEqual(await b.listSubkeys(MAIN), []);
  assert.deepEqual([...s.durable.keys()].sort(), [INDEX, `${INDEX}/s2`]);
  // (and the session written again, by the store that wrote it before, starts anew)
  await a.append(MAIN, [entry(5)]);
  assert.deepEqual(await b.load(MAIN), [entry(5)]);
  // (or deleted by another while this one's producer still counts its batches)
  await b.delete(MAIN);
  await a.append(MAIN, [entry(6)]);
  assert.deepEqual(await b.load(MAIN), [entry(6)]);
});

test('an entry larger than a request is stored in parts, which any SDK reads', async (t) => {
  // Why: the door takes about 3.75 MiB a request, and a pasted image or a document is an entry
  // larger than that: refused, the session would be resumed without it, and without what came
  // before it. A part ends between two characters: half of one is no text to another language.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  // (of two texts of pairs a character apart, a cut every so many characters splits one's)
  const pairs = ['', 'x'].map((x, i) => entry(10 + i, { image: x + '\u{1F30D}'.repeat(700_000) }));
  const big = [entry(0), entry(1, { image: '\u{1F30D}"\\é'.repeat(700_000) }), entry(2, { image: '漢'.repeat(3_000_000) }), entry(3), ...pairs];
  await a.append(MAIN, big);
  await a.append(MAIN, [entry(4)]);
  assert.deepEqual(await a.load(MAIN), [...big, entry(4)]);
  const sent = [...s.durable.get(`${INDEX}/s1`).producers.values()].flat();
  assert.ok(sent.length > 2);
  assert.ok(Math.max(...sent.map((b) => Buffer.byteLength(b))) < 3_500_000);
  const messages = s.durable.get(`${INDEX}/s1`).messages;
  assert.ok(messages.filter((m) => m.startsWith('[')).every((m) => JSON.parse(m)[2].isWellFormed()));
  // (an entry whose last part never came is no entry)
  messages.splice(2, 1);
  assert.deepEqual(await a.load(MAIN), [entry(0), ...big.slice(2), entry(4)]);
});

test('a key that is no stream\'s name is hashed, as the Python SDK\'s is', async (t) => {
  // Why: a project's key is as long as its directory's path, and a node's name at most 255
  // bytes; "a/b" of one key must not be another key's stream, nor ".." leave the store's. The
  // names are the format: a store in either language finds the other's sessions.
  const [s, c] = await door(t);
  const a = new Leader0SessionStore(c);
  const keys = [
    { projectKey: 'p'.repeat(200), sessionId: 's'.repeat(200), subpath: 'x/'.repeat(100) },
    { projectKey: '..', sessionId: 'a/b' },
    { projectKey: '..', sessionId: 'a', subpath: 'b' },
    { projectKey: '..', sessionId: 'a', subpath: '../b' },
  ];
  for (const [i, key] of keys.entries()) await a.append(key, [entry(i)]);
  for (const [i, key] of keys.entries()) assert.deepEqual(await a.load(key), [entry(i)]);
  assert.ok([...s.durable.keys()].every((n) => n.length <= 255 && !n.includes('..')));
  assert.deepEqual((await a.listSubkeys({ projectKey: '..', sessionId: 'a' })).sort(), ['../b', 'b']);
  // (Python: hashlib.sha256(b"..").hexdigest())
  assert.ok(s.durable.has('acme/claude/5ec1f7e700f37c3d0b2981d04855fc34b94aaa15457b05ca571817442d228f81'));
});

const SESSIONS = fc.constantFrom('s1', 's2', 's3');

test('props: the last record is the latest session whatever the clocks said', () => {
  // Why: `continue` resumes the session with the largest time. The records' times are their
  // machines' clocks, which differ: the index's order decides, and a session's time only grows.
  const record = fc.record({ session: SESSIONS, what: fc.constantFrom('', 'sub', 'gone'), ms: fc.integer({ min: 1e12, max: 1e13 }) });
  fc.assert(
    fc.property(fc.array(record), (log) => {
      const [records, live] = [[], new Map()];
      let before = 0;
      for (const { session, what, ms } of log) {
        records.push({ session, ms, ...(what === 'gone' ? { gone: true } : what ? { sub: 'a' } : {}) });
        const now = [...fold(records)].filter(([, v]) => v.mtime !== undefined).sort((a, b) => a[1].mtime - b[1].mtime);
        live.delete(what === 'sub' ? '' : session);
        if (!what) {
          live.set(session, true); // (a Map keeps the order of what was set last)
          const [last, { mtime }] = now.at(-1);
          assert.equal(last, session);
          assert.ok(mtime > before && mtime >= ms);
          before = mtime;
        }
        assert.deepEqual(now.map(([id]) => id), [...live.keys()]);
      }
    }),
  );
});

test('model: a store agrees with what the SDK was told', async () => {
  // Why: the store's model (crates/models/src/session_store.rs) on the code: the SDK tries a
  // batch three times and drops it, answers are lost, processes restart. After every step each
  // transcript holds the batches whose append returned, once each and in order, and beside them
  // only batches the SDK was told failed; the index holds a batch once, names every session that
  // holds an entry, and the last one written last.
  const step = fc.record({
    sid: SESSIONS,
    sub: fc.constantFrom(undefined, undefined, 'subagents/agent-1'),
    op: fc.constantFrom('append', 'append', 'append', 'delete', 'restart'),
    faults: fc.array(fc.constantFrom(undefined, undefined, '503', '503-stored', 'reset-stored', '401', '400'), { maxLength: 8 }),
  });
  await fc.assert(
    fc.asyncProperty(fc.array(step, { maxLength: 12 }), async (steps) => {
      const s = await fake({ pageSize: 3 });
      try {
        const c = new Leader0({ url: s.url, key: 'good', retries: 0 });
        let [store, n, last] = [new Leader0SessionStore(c), 0, undefined];
        const tried = new Map(); // (a transcript -> its key, each batch, and those whose append returned)
        for (const { sid, sub, op, faults } of steps) {
          const key = { projectKey: 'proj', sessionId: sid, ...(sub && { subpath: sub }) };
          const id = `${sid}/${sub ?? ''}`;
          if (op === 'restart') {
            store = new Leader0SessionStore(c);
            continue;
          }
          if (op === 'delete') {
            await store.delete(key);
            for (const k of [...tried.keys()]) if (k === id || (!sub && k.startsWith(`${sid}/`))) tried.delete(k);
            if (last === sid && !sub) last = undefined;
            continue;
          }
          n++;
          if (!tried.has(id)) tried.set(id, { key, all: [], done: [] });
          tried.get(id).all.push(n);
          s.faults = [...faults];
          for (let i = 0; i < 3; i++) {
            try {
              await store.append(key, [{ type: 'x', n }]);
              tried.get(id).done.push(n);
              if (!sub) last = sid;
              break;
            } catch {
              if (!sub) last = undefined; // (its record may be stored)
            }
          }
          s.faults = [];
          const listed = new Map((await store.listSessions('proj')).map((x) => [x.sessionId, x.mtime]));
          for (const { key: k, all, done } of tried.values()) {
            const got = ((await store.load(k)) ?? []).map((e) => e.n);
            assert.deepEqual(got, [...new Set(got)].sort((a, b) => a - b));
            assert.ok(done.every((x) => got.includes(x)) && got.every((x) => all.includes(x)));
            if (got.length && !k.subpath) assert.ok(listed.has(k.sessionId));
            if (got.length && k.subpath) assert.ok((await store.listSubkeys(k)).includes(k.subpath));
          }
          if (last) assert.equal([...listed].sort((a, b) => b[1] - a[1])[0][0], last);
          assert.ok(stored(s, INDEX).filter((r) => !r.gone).length <= n);
        }
      } finally {
        await s.close();
      }
    }),
    { numRuns: 60 },
  );
});
