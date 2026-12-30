// The LangGraph checkpointer (gateway/langgraph.js) on a door in this process. Against a real
// gateway: LangGraph's conformance suite and the two runners of crates/acceptance-agents. The
// Python SDK's has the same tests.
import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { ERROR, JsonPlusSerializer, MemorySaver, TASKS, emptyCheckpoint } from '@langchain/langgraph-checkpoint';
import { Annotation, Command, START, StateGraph, interrupt } from '@langchain/langgraph';
import fc from 'fast-check';
import { Leader0 } from '../../gateway/index.js';
import { CheckpointConflict, Leader0Saver, SIZES } from '../../gateway/langgraph.js';
import { fake } from './fake.js';

const whole = { ...SIZES };
afterEach(() => Object.assign(SIZES, whole));
/** State records before every append, and records in parts. */
const tiny = () => Object.assign(SIZES, { every: 1, ratio: 0, part: 200, body: 1200 });

const THREADS = ['a', 'b/é with a space, which is no name of a stream'];
const SPACES = ['', 'sub:1'];
const number = (n) => String(n).padStart(4, '0');
const config = (thread_id, checkpoint_ns = '', id = undefined) => ({ configurable: { thread_id, checkpoint_ns, ...(id && { checkpoint_id: id }) } });
const all = async (list) => {
  const got = [];
  for await (const c of list) got.push(c);
  return got;
};
const idsOf = async (list) => (await all(list)).map((c) => c.checkpoint.id);

/** A checkpoint of `values`: channel -> [version, value]. */
function put(saver, thread, id, parent, { ns = '', values = {}, v = 4, ...metadata } = {}) {
  const of = (pick) => Object.fromEntries(Object.entries(values).flatMap(([c, [n, x]]) => pick(c, n, x)));
  const channel_values = of((c, _, x) => (x === null ? [] : [[c, x]]));
  const channel_versions = of((c, n) => [[c, n]]);
  const checkpoint = { ...emptyCheckpoint(), v, id, ts: '2026-01-01T00:00:00.000Z', channel_values, channel_versions };
  return saver.put(config(thread, ns, parent), checkpoint, { source: 'loop', step: 1, parents: {}, ...metadata }, channel_versions);
}

async function door(t) {
  const s = await fake({ pageSize: 3 });
  t.after(() => s.close());
  const saver = (options) => {
    const leader0 = new Leader0({ url: s.url, key: 'good', retries: 2, backoffMs: 0.1 });
    return Object.assign(new Leader0Saver(leader0, options), { leader0 });
  };
  return [s, saver];
}

/** Before each of the saver's next appends, the next of `steps` runs (undefined: none). 'lost': it
 *  is stored, and its answer lost: sent again after the step that follows, the stream has moved. */
function between(saver, ...steps) {
  const real = saver.leader0._ask.bind(saver.leader0);
  saver.leader0._ask = async (method, ...args) => {
    const step = method === 'POST' && steps.shift();
    if (step === 'lost') {
      await real(method, ...args);
      await steps.shift()();
    } else if (step) await step();
    return real(method, ...args);
  };
}

// (a version of a channel has one value, as a graph's has, the last none)
const value = (c, n) => (n === 4 ? null : n === 3 ? `${c}é"\n`.repeat(90) : { [c]: n });
// (most in one place, where they meet)
const where = fc.oneof(fc.constant([THREADS[0], '']), fc.tuple(fc.constantFrom(...THREADS), fc.constantFrom(...SPACES)));
const ident = fc.integer({ min: 1, max: 5 }).map(number);
const maybe = (a) => fc.option(a, { nil: undefined });
const step = fc.oneof(
  fc.tuple(fc.constant('put'), where, ident, maybe(ident), fc.dictionary(fc.constantFrom('x', 'y', 'z'), fc.integer({ min: 1, max: 4 })), fc.integer({ min: 0, max: 1 }), fc.constantFrom(4, 4, 3), fc.constantFrom({}, { x: [1, 1] })),
  fc.tuple(fc.constant('writes'), where, ident, fc.constantFrom('t1', 't2'), fc.array(fc.tuple(fc.constantFrom('x', 'y', ERROR, TASKS), fc.integer({ min: 0, max: 9 })), { minLength: 1, maxLength: 3 }), fc.constantFrom('', 'p')),
  fc.tuple(fc.constant('get'), where, maybe(ident)),
  fc.tuple(fc.constant('history'), where, maybe(ident)),
  fc.tuple(fc.constant('list'), maybe(where), maybe(ident), maybe(fc.integer({ min: 0, max: 3 })), fc.integer({ min: 0, max: 1 })),
  fc.tuple(fc.constant('delete'), fc.constantFrom(...THREADS)),
  fc.tuple(fc.constant('restart')),
  fc.tuple(fc.constant('fault'), fc.constantFrom('503', '503-stored', 'reset-stored', '429')),
);

test("model: it answers as LangGraph's in-memory saver whatever was compacted, lost or restarted", async (t) => {
  // Why: LangGraph's own saver says what a checkpointer answers. Ours must say the same from any
  // process, after a restart, with records in parts, state records at any point and answers lost
  // (model rules `by_id`, `keep_early`, `keep_parts`, `floor`).
  const [s, saver] = await door(t);
  let n = 0;
  const run = async (steps, [every, ratio, part]) => {
    Object.assign(SIZES, { every, ratio, part, body: 6 * part });
    const prefix = `run-${n++}`;
    const reference = new MemorySaver();
    const savers = [saver({ prefix, threads: 0 }), saver({ prefix })];
    for (const [who, [op, ...args]] of steps) {
      const both = [savers[who], reference];
      if (op === 'put') {
        const [[thread, ns], id, parent, versions, runs, v, counters_since_delta_snapshot] = args;
        const values = Object.fromEntries(Object.entries(versions).map(([c, version]) => [c, [version, value(c, version)]]));
        // (an older one, as a graph's is: LangGraph's saver walks a ring of them for ever)
        for (const each of both) await put(each, thread, id, parent < id ? parent : undefined, { ns, values, v, run: runs, counters_since_delta_snapshot });
      } else if (op === 'writes') {
        const [[thread, ns], id, task, writes, path] = args;
        for (const each of both) await each.putWrites(config(thread, ns, id), writes, task, path);
      } else if (op === 'delete') {
        // (one that may be applied is not sent again but by its caller)
        for (const each of both) await each.deleteThread(args[0]).catch(() => each.deleteThread(args[0]));
      }
      else if (op === 'restart') savers[who] = saver({ prefix });
      else if (op === 'fault') s.faults = [args[0]];
      else if (op === 'get') {
        const [mine, its] = await Promise.all(both.map((each) => each.getTuple(config(...args[0], args[1]))));
        assert.deepEqual(mine, its);
      } else if (op === 'history') {
        const options = { config: config(...args[0], args[1]), channels: ['x', 'y'] };
        const [mine, its] = await Promise.all(both.map((each) => each.getDeltaChannelHistory(options)));
        assert.deepEqual(mine, its);
      } else {
        const [of, before, limit, runs] = args;
        const options = { filter: { run: runs }, before: before && config('', '', before), limit };
        const said = await Promise.all(both.map((each) => all(each.list(of ? config(...of) : {}, options))));
        // (which of the threads and namespaces comes first is each saver's)
        const key = (c) => JSON.stringify([c.config.configurable.thread_id, c.config.configurable.checkpoint_ns]);
        if (of) assert.deepEqual(...said);
        else if (limit !== undefined) assert.equal(said[0].length, said[1].length);
        else assert.deepEqual(...said.map((l) => l.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0))));
      }
    }
    s.faults = [];
    for (const thread of THREADS) {
      for (const ns of SPACES) {
        for (const id of [undefined, ...[1, 2, 3, 4, 5].map(number)]) {
          const at = config(thread, ns, id);
          assert.deepEqual(await saver({ prefix }).getTuple(at), await reference.getTuple(at), JSON.stringify(at));
        }
      }
    }
  };
  const steps = fc.array(fc.tuple(fc.integer({ min: 0, max: 1 }), step), { maxLength: 25 });
  await fc.assert(fc.asyncProperty(steps, fc.constantFrom([1, 0, 150], [900, 2, 300], [whole.every, whole.ratio, whole.part]), run), { numRuns: 150 });
});

test('a checkpoint stored late has the writes a state record left out', async (t) => {
  // Why (model rule `floor`): a state record leaves out the writes of checkpoints that are not the
  // latest. One of those put after it must not be answered as if it had none.
  const [, saver] = await door(t);
  tiny();
  const a = saver();
  await a.putWrites(config('t', '', number(2)), [['x', 'early']], 't1');
  await put(a, 't', number(5));
  await put(a, 't', number(2));
  assert.deepEqual((await saver().getTuple(config('t', '', number(2)))).pendingWrites, [['t1', 'x', 'early']]);
});

test('writes stored before their checkpoint outlive a state record', async (t) => {
  // Why (model rule `keep_early`): LangGraph stores a task's writes and its checkpoint at once, so
  // writes may be stored first, and a state record between them must carry them.
  const [, saver] = await door(t);
  tiny();
  const a = saver();
  await put(a, 't', number(1));
  await a.putWrites(config('t', '', number(2)), [['x', 'early']], 't1');
  await a.putWrites(config('t', '', number(1)), [['x', 'other']], 't1');
  await put(a, 't', number(2), number(1));
  assert.deepEqual((await saver().getTuple(config('t'))).pendingWrites, [['t1', 'x', 'early']]);
});

test('of two runs from one checkpoint one goes on', async (t) => {
  // Why (model rules `expect`, `judge_again`): what `exclusive` promises. The run refused is told
  // which checkpoint it lost to, no checkpoint of it is stored, and it goes on from there.
  const [, saver] = await door(t);
  const [a, b] = [saver({ exclusive: true }), saver({ exclusive: true })];
  await put(a, 't', number(1));
  assert.ok(await b.getTuple(config('t')));
  between(a, () => put(b, 't', number(2), number(1), { values: { x: [1, 'b'] } }));
  await assert.rejects(put(a, 't', number(3), number(1)), (e) => e instanceof CheckpointConflict && e.status === 409 && /thread t went on to checkpoint 0002 from 0001/.test(e.message));
  assert.deepEqual(await idsOf(saver().list(config('t'))), [number(2), number(1)]);
  assert.deepEqual((await a.getTuple(config('t'))).checkpoint.channel_values, { x: 'b' });
  await put(a, 't', number(3), number(2));
  await assert.rejects(put(b, 't', number(4)), CheckpointConflict);
  // (another namespace is another line, and a fork is meant to leave it)
  await put(b, 't', number(4), undefined, { ns: 'sub:1' });
  await put(b, 't', number(4), number(1), { source: 'fork' });
  // (one that is not exclusive goes on from anywhere)
  await put(saver(), 't', number(5), number(1));
});

test('a checkpoint stored whose answer was lost is not refused', async (t) => {
  // Why (model rule `by_id`): the run it was refused to would stop, though the thread went on from
  // its checkpoint. Nor are its writes stored a second time, over another's since.
  const [, saver] = await door(t);
  const [a, b] = [saver({ exclusive: true }), saver({ exclusive: true })];
  await put(a, 't', number(1));
  between(a, 'lost', () => put(b, 't', number(3), number(2)));
  await put(a, 't', number(2), number(1));
  const last = (saver, text) => saver.putWrites(config('t', '', number(3)), [[ERROR, text]], 't1');
  between(a, 'lost', () => last(b, 'b'));
  await last(a, 'a');
  assert.deepEqual((await a.getTuple(config('t'))).pendingWrites, [['t1', ERROR, 'b']]);
  assert.equal((await all(a.list(config('t')))).length, 3);
});

test("the rest of a long checkpoint is judged after another's", async (t) => {
  // Why (model rule `judge_rest`): a checkpoint in several requests is stored with the last.
  // Another run's that came between them won.
  const [, saver] = await door(t);
  const [a, b] = [saver({ exclusive: true }), saver({ exclusive: true })];
  await put(a, 't', number(1));
  Object.assign(SIZES, { part: 200, body: 1200 });
  between(a, undefined, () => put(b, 't', number(2), number(1)));
  await assert.rejects(put(a, 't', number(3), number(1), { values: { x: [1, 'x'.repeat(2000)] } }), CheckpointConflict);
  assert.deepEqual(await idsOf(b.list(config('t'))), [number(2), number(1)]);
});

test('calls made at once are stored in their order', async (t) => {
  // Why: a run may put a checkpoint before the one it goes on from was stored, and an exclusive
  // saver would refuse it if the second overtook the first (a longer one takes longer to encode).
  const [, saver] = await door(t);
  class Slow extends JsonPlusSerializer {
    async dumpsTyped(v) {
      if (JSON.stringify(v)?.includes('slow')) await new Promise((ok) => setTimeout(ok, 20));
      return super.dumpsTyped(v);
    }
  }
  const a = saver({ exclusive: true, serde: new Slow() });
  await Promise.all([
    put(a, 't', number(1), undefined, { values: { x: [1, 'slow'] } }),
    put(a, 't', number(2), number(1)),
    ...[0, 1, 2, 3].map((n) => a.putWrites(config('t', '', number(2)), [['x', n]], `t${n}`)),
  ]);
  assert.deepEqual((await a.getTuple(config('t'))).pendingWrites.map((w) => w[2]), [0, 1, 2, 3]);
});

test('a value that does not serialize fails its call alone', async (t) => {
  const [, saver] = await door(t);
  class Picky extends JsonPlusSerializer {
    async dumpsTyped(v) {
      if (v === 'bad') throw new Error('not that');
      return super.dumpsTyped(v);
    }
  }
  const a = saver({ serde: new Picky() });
  await put(a, 't', number(1));
  // (the first is slow: the second fails while it waits its turn, which no one handles yet)
  between(a, () => new Promise((ok) => setTimeout(ok, 50)));
  const calls = ['slow', 'bad', 'good'].map((v) => a.putWrites(config('t', '', number(1)), [['x', v]], v));
  assert.deepEqual((await Promise.allSettled(calls)).map((r) => r.status), ['fulfilled', 'rejected', 'fulfilled']);
  assert.deepEqual((await a.getTuple(config('t'))).pendingWrites, [['good', 'x', 'good'], ['slow', 'x', 'slow']]);
});

test('a thread deleted by another process begins again', async (t) => {
  // Why: a process that held the thread must not answer from it, nor store on it, and one deleted
  // and made again as long is not the one it held.
  const [, saver] = await door(t);
  const [a, b] = [saver(), saver()];
  await put(a, 't', number(1));
  await b.deleteThread('t');
  assert.equal(await a.getTuple(config('t')), undefined);
  await put(a, 't', number(1));
  await b.deleteThread('t');
  await put(b, 't', number(2));
  assert.equal(await a.getTuple(config('t', '', number(1))), undefined);
  await put(b, 't', number(3));
  await b.deleteThread('t');
  await put(b, 't', number(4));
  assert.deepEqual(await idsOf(a.list(config('t'))), [number(4)]);
  between(a, () => b.deleteThread('t'));
  await put(a, 't', number(5));
  assert.deepEqual(await idsOf(b.list({})), [number(5)]);
  await b.deleteThread('never there');
});

test('a thread deleted and written again as a long checkpoint goes in has all of it', async (t) => {
  // Why: what of it went into the stream that was deleted is gone with it. The rest alone would be
  // told stored, and never read.
  const [, saver] = await door(t);
  const [a, b] = [saver(), saver()];
  await put(a, 't', number(1));
  Object.assign(SIZES, { part: 200, body: 1200 });
  between(a, undefined, async () => {
    // (not as long as it was: docs/LANGGRAPH.md says what that would do)
    await b.deleteThread('t');
    for (let n = 0; n < 5; n++) await put(b, 't', number(2));
  });
  await put(a, 't', number(3), number(1), { values: { x: [1, 'x'.repeat(2000)] } });
  assert.deepEqual((await saver().getTuple(config('t'))).checkpoint.channel_values, { x: 'x'.repeat(2000) });
});

test('a process that held a thread deleted and written again does not store on what it held', async (t) => {
  // Why: a stream created again starts its offsets again, so the end this process read of the one
  // deleted may be where the new one ends. Its records, judged against what it held, and its state
  // record would go on the new one, and every reader would open the thread without what was
  // written to it (model rule `producer`, checkpoint_saver/MC_saver_deleted_offset_alone).
  const [, saver] = await door(t);
  tiny();
  const [a, b] = [saver(), saver()];
  await a.putWrites(config('t', '', number(1)), [['x', 0]], 't1');
  await b.deleteThread('t');
  await b.putWrites(config('t', '', number(5)), [['x', 0]], 't1');
  await a.putWrites(config('t', '', number(1)), [['x', 0]], 't1');
  await put(b, 't', number(5));
  for (const each of [a, b, saver()]) assert.deepEqual((await each.getTuple(config('t', '', number(5)))).pendingWrites, [['t1', 'x', 0]]);
});

test('a thread deleted and written again after a process read it, before it appends, keeps what was written', async (t) => {
  // Why: reading the thread before each append does not close it: the stream may be deleted and
  // written again between that read and the append (checkpoint_saver/MC_saver_deleted_read_first).
  const [, saver] = await door(t);
  tiny();
  const [a, b] = [saver(), saver()];
  await a.putWrites(config('t', '', number(1)), [['x', 0]], 't1');
  await a.getTuple(config('t'));
  between(a, async () => {
    await b.deleteThread('t');
    await b.putWrites(config('t', '', number(5)), [['x', 0]], 't1');
  });
  await a.putWrites(config('t', '', number(1)), [['x', 0]], 't1');
  await put(b, 't', number(5));
  for (const each of [a, b, saver()]) assert.deepEqual((await each.getTuple(config('t', '', number(5)))).pendingWrites, [['t1', 'x', 0]]);
});

test('a thread copied back to its id after a delete is written again', async (t) => {
  // Why: Python's copy_thread is a fork, whose stream knows none of its source's producers,
  // though it holds the source's records, and those of the thread before the delete under its own
  // id. The next record must not go on as their producer: refused for ever, nothing more would be
  // stored on it (model rule `producer`). As Python leaves one copied back: t's records, then u's.
  const [s, saver] = await door(t);
  await put(saver(), 't', number(1));
  const [name] = [...s.durable.keys()];
  const held = s.durable.get(name).messages.map((m) => JSON.parse(m));
  const copy = { k: 'copy', i: 'c', t: 'u', b: held[0].b, p: ['u-producer', 0] };
  s.durable.set(name, { messages: [...held, copy].map((m) => JSON.stringify(m)), producers: new Map() });
  for (const [each, id] of [[saver(), 2], [saver(), 3]]) await put(each, 't', number(id), number(id - 1));
  assert.deepEqual(await idsOf(saver().list(config('t'))), [number(3), number(2), number(1)]);
});

test("a bad request of a state record fails the put, and is not taken for another stream's", async (t) => {
  // Why: a 400 is the stream's having moved only when it is the door's answer to a producer it
  // does not know. Any other, read as moved, would be dropped with the state record, a put told
  // stored though every state record after it is refused the same way.
  const [s, saver] = await door(t);
  tiny();
  const a = saver();
  await put(a, 't', number(1));
  s.faults = ['400'];
  await assert.rejects(put(a, 't', number(2), number(1)), (e) => e.status === 400 && e.message === 'refused: 400');
  await put(a, 't', number(2), number(1));
});

test('a checkpoint of a clock that is behind is refused', async (t) => {
  // Why (model rule `newer`): the latest is the one with the greatest id, a time. An older one
  // stored on the latest would leave it the latest, and another run would go on from it too.
  const [, saver] = await door(t);
  const a = saver({ exclusive: true });
  await put(a, 't', number(5));
  for (const source of ['loop', 'fork']) {
    await assert.rejects(put(a, 't', number(3), number(5), { source }), /0003 is older than the thread's latest, 0005: .* clock/);
  }
  // (its own again is a retry)
  await put(a, 't', number(5));
  await put(a, 't', number(6), number(5));
});

const Said = Annotation.Root({ said: Annotation({ reducer: (a, b) => a.concat(b), default: () => [] }) });

test('two branches of a thread keep their own values', async (t) => {
  // Why: two runs that go on from one checkpoint give a channel its next version each. With one
  // version for both, the value stored last would be read in both branches.
  const [, saver] = await door(t);
  const echo = (s) => ({ said: [`re: ${s.said.at(-1)}`] });
  const graph = new StateGraph(Said).addNode('echo', echo).addEdge(START, 'echo').compile({ checkpointer: saver() });
  await graph.invoke({ said: ['hi'] }, config('t'));
  const hi = await graph.getState(config('t'));
  const said = [];
  for (const word of ['a', 'b']) said.push((await graph.invoke({ said: [word] }, hi.config)).said);
  assert.deepEqual(said, [['hi', 're: hi', 'a', 're: a'], ['hi', 're: hi', 'b', 're: b']]);
  const ends = (await all(graph.getStateHistory(config('t')))).filter((h) => !h.next.length).map((h) => h.values.said);
  assert.deepEqual(ends.sort((x, y) => (String(x) < String(y) ? -1 : 1)), [hi.values.said, ...said]);
});

test("a replay answers as the in-memory saver's", async (t) => {
  // Why: one process that replays an older checkpoint is no second run, though the subgraph's
  // namespace, the same in each turn, went on since. Refused there, the thread's latest is a fork
  // whose resume is answered with an older turn's.
  const [, saver] = await door(t);
  const run = async (checkpointer, durability) => {
    const sub = new StateGraph(Said)
      .addNode('saw', (s) => ({ said: [`saw ${s.said.length}`] }))
      .addNode('ask', () => ({ said: [`ans:${interrupt('q')}`] }))
      .addEdge(START, 'saw')
      .addEdge('saw', 'ask')
      .compile({ checkpointer: true });
    const node = async (s, c) => ({ said: [(await sub.invoke({ said: ['in'] }, c)).said.at(-1)] });
    const graph = new StateGraph(Said).addNode('sub', node).addEdge(START, 'sub').compile({ checkpointer });
    const at = { ...config('t'), durability };
    for (const n of [1, 2]) {
      await graph.invoke({ said: [`turn ${n}`] }, at);
      await graph.invoke(new Command({ resume: `r${n}` }), at);
    }
    const old = (await all(graph.getStateHistory(at))).filter((h) => h.next[0] === 'sub').at(-1);
    await graph.invoke(null, { ...old.config, durability });
    return (await graph.invoke(new Command({ resume: 'new' }), at)).said;
  };
  for (const durability of ['sync', 'exit']) {
    const want = await run(new MemorySaver(), durability);
    for (const exclusive of [true, false]) {
      const got = await run(saver({ exclusive, prefix: `${durability}-${exclusive}` }), durability);
      assert.deepEqual(got, want, `${durability}, exclusive: ${exclusive}`);
    }
  }
});

test('a replay that completes a step is stored, but for an exclusive one stored at its end alone', async (t) => {
  // Why: with `exit` LangGraph never says that it was a replay (no checkpoint of source `fork`), so
  // it is what a run that lost is. docs/LANGGRAPH.md says so.
  const [, saver] = await door(t);
  const run = async (checkpointer, durability) => {
    const graph = new StateGraph(Said)
      .addNode('a', () => ({ said: ['a'] }))
      .addNode('b', () => ({ said: ['b'] }))
      .addEdge(START, 'a')
      .addEdge('a', 'b')
      .compile({ checkpointer });
    const at = { ...config('t'), durability: 'sync' };
    for (const said of [['1'], ['2']]) await graph.invoke({ said }, at);
    const old = (await all(graph.getStateHistory(at))).filter((h) => h.next[0] === 'a').at(-1);
    return (await graph.invoke(null, { ...old.config, durability })).said;
  };
  for (const durability of ['sync', 'async', 'exit']) {
    for (const exclusive of [true, false]) {
      const got = run(saver({ exclusive, prefix: `${durability}-${exclusive}` }), durability);
      if (exclusive && durability === 'exit') await assert.rejects(got, CheckpointConflict);
      else assert.deepEqual(await got, ['1', 'a', 'b'], `${durability}, exclusive: ${exclusive}`);
    }
  }
});

test("a delete whose answer was lost is not sent again: another's thread may be there", async (t) => {
  const [s, saver] = await door(t);
  const [a, b] = [saver(), saver()];
  await put(a, 't', number(1));
  const real = globalThis.fetch;
  t.after(() => (globalThis.fetch = real));
  let begun = 0;
  const lost = new Leader0({
    url: s.url,
    key: 'good',
    backoffMs: 0.1,
    fetch: async (url, init) => {
      const res = await real(url, init);
      if (init.method !== 'DELETE') return res;
      if (!begun++) await put(b, 't', number(2));
      throw new TypeError('the connection is lost');
    },
  });
  await assert.rejects(new Leader0Saver(lost).deleteThread('t'));
  assert.deepEqual(await idsOf(b.list(config('t'))), [number(2)]);
});

test('a prefix may end with a slash, and a thread\'s id be a number', async (t) => {
  const [s, saver] = await door(t);
  await put(saver({ prefix: '/lg/' }), 7, number(1));
  assert.deepEqual([...s.durable.keys()], ['acme/lg/7']);
  assert.deepEqual((await saver({ prefix: 'lg' }).getTuple(config('7'))).checkpoint.id, number(1));
});

test('no part of a record ends within a character', async (t) => {
  // Why: half of one is no text, and the door refuses it.
  const [s, saver] = await door(t);
  tiny();
  await put(saver(), 't', number(1), undefined, { values: { x: [1, `${'😀'.repeat(500)}a${'😀'.repeat(500)}`] } });
  const parts = [...s.durable.values()][0].messages.map((m) => JSON.parse(m)).filter((m) => m.k === 'part');
  assert.ok(parts.length > 10 && parts.every((m) => m.text.isWellFormed()));
});

test('the threads used last are held, and no more', async (t) => {
  const [, saver] = await door(t);
  const a = saver({ threads: 2 });
  let whole = 0;
  const real = a.leader0._ask.bind(a.leader0);
  a.leader0._ask = (method, at, ...rest) => {
    whole += method === 'GET' && !at.includes('message=');
    return real(method, at, ...rest);
  };
  for (const id of ['a', 'b', 'c']) await put(saver(), id, number(1));
  const reads = async (id) => {
    whole = 0;
    await a.getTuple(config(id));
    return whole > 0;
  };
  const got = [];
  for (const id of ['a', 'b', 'a', 'c', 'a', 'b']) got.push(await reads(id));
  assert.deepEqual(got, [true, true, false, true, false, true]);
});

test("two runs within one checkpoint's subgraph are judged", async (t) => {
  // Why: what lets a replay's subgraph begin again must not let a second run in after it.
  const [, saver] = await door(t);
  const [a, b] = [saver({ exclusive: true }), saver({ exclusive: true })];
  const sub = (root) => ({ ns: 'sub', parents: { '': number(root) } });
  await put(a, 't', number(1));
  await put(a, 't', number(2), undefined, sub(1));
  await put(a, 't', number(3), number(1));
  await put(b, 't', number(4), undefined, sub(3));
  await assert.rejects(put(a, 't', number(5), undefined, sub(3)), CheckpointConflict);
  // (nor one of a checkpoint that is not the thread's latest)
  await assert.rejects(put(a, 't', number(5), undefined, sub(1)), CheckpointConflict);
});

test('a long thread opens from its state record', async (t) => {
  // Why: opening a thread must not read all of it. The first answer of a new process costs the
  // state record and what came after it, whatever came before.
  const [, saver] = await door(t);
  SIZES.every = 4000;
  const a = saver();
  for (let n = 1; n < 60; n++) await put(a, 't', number(n), n > 1 ? number(n - 1) : undefined, { values: { x: [n, 'v'.repeat(500)] } });
  const b = saver();
  const real = b.leader0._ask.bind(b.leader0);
  let read = 0;
  b.leader0._ask = async (...args) => {
    const got = await real(...args);
    read += got.messages.length;
    return got;
  };
  assert.equal((await b.getTuple(config('t'))).checkpoint.id, number(59));
  assert.ok(read < 20, `${read} messages`);
  assert.deepEqual((await b.getTuple(config('t', '', number(3)))).checkpoint.channel_values, { x: 'v'.repeat(500) });
  assert.equal((await all(b.list(config('t')))).length, 59);
});

test("a refusal that is no conflict is the door's, and a config that names no thread is refused", async (t) => {
  const [s, saver] = await door(t);
  const a = saver({ exclusive: true });
  await put(a, 't', number(1));
  s.faults = ['400'];
  await assert.rejects(put(a, 't', number(2), number(1)), (e) => e.status === 400 && !(e instanceof CheckpointConflict));
  // (a 409 that is not of the end: said, not tried for ever)
  s.faults = ['409'];
  await assert.rejects(put(a, 't', number(2), number(1)), (e) => e.status === 409 && !(e instanceof CheckpointConflict));
  await assert.rejects(a.put({}, emptyCheckpoint(), {}, {}), /thread_id/);
  await assert.rejects(a.putWrites(config('t'), [], 't1'), /checkpoint_id/);
  assert.equal(await a.getTuple({}), undefined);
});
