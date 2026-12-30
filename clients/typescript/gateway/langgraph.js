// A LangGraph checkpointer (`BaseCheckpointSaver`) on Leader0: a thread's checkpoints in a stream.
// A thread is a JSON stream of the gateway's Durable Streams door, `<prefix>/<thread>` under the
// key's first prefix, which holds the checkpoints of all its namespaces, the values of their
// channels and the writes of their tasks. Every append says where the thread ended when this
// process read it, as the next batch of the producer whose batch it read last, so the state held
// here is always the stream's: another process's records are read before this one's go after
// them, and a stream deleted and created again, whose offsets start again, refuses the records
// of a process that held the one deleted. The Python SDK's (leader0_client.langgraph) keeps the same
// records, of values its own serializer wrote. Model: crates/models/src/checkpoint_saver.rs.
// Tested with @langchain/langgraph-checkpoint 1.2.3.
import { createHash } from 'node:crypto';
import { BaseCheckpointSaver, TASKS, WRITES_IDX_MAP, compareWritesSortKeys, copyCheckpoint, getCheckpointId, maxChannelVersion } from '@langchain/langgraph-checkpoint';
import { DurableStream, Moved } from './durable.js';
import { Leader0Error } from './index.js';

// The door takes about 3.75 MiB a request: a record over `part` characters goes in parts, and a
// request ends before `body` bytes. A state record is written once `every` bytes of records came
// after the last one, and `ratio` times its own: about what opening a thread reads at most.
// (an object: the tests make them small)
export const SIZES = { part: 1 << 20, body: 3 << 20, every: 1 << 20, ratio: 4 };
const EMPTY = ['empty', ''];

/** An `exclusive` saver's checkpoint was refused, and not stored: the thread went on from its
 *  parent already, in another run. Read the thread again before going on. */
export class CheckpointConflict extends Leader0Error {}

/** The state held came from a state record, which left out what was asked: the whole log says. */
class Unknown extends Error {}

const json = JSON.stringify;
const size = (m) => Buffer.byteLength(json(m));
const at = (thread_id, checkpoint_ns, checkpoint_id) => ({ configurable: { thread_id, checkpoint_ns, checkpoint_id } });

const dumps = async (serde, v) => {
  const [kind, data] = await serde.dumpsTyped(v);
  return [kind, Buffer.from(data).toString('base64')];
};
const loads = (serde, [kind, data]) => serde.loadsTyped(kind, new Uint8Array(Buffer.from(data, 'base64')));

/** What a thread's records say, folded in their order. Each map's key is the JSON of its parts. */
class State {
  /** [ns, id] -> { ns, id, checkpoint, metadata, parent } */
  checkpoints = new Map();
  /** [ns, channel, version] -> the value as its serializer gave it: its type, and its bytes in base64 */
  blobs = new Map();
  /** [ns, id] -> ([task, index] -> { task, idx, channel, value, path }) */
  writes = new Map();
  /** the parts so far of the records not whole yet */
  parts = new Map();
  /** From a state record: the newest checkpoint of each namespace then. Of what is not newer it
   *  holds what the record kept alone. null: from the thread's start. */
  floor = null;

  latest(ns) {
    let last;
    for (const c of this.checkpoints.values()) if (c.ns === ns && !(c.id <= last)) last = c.id;
    return last;
  }

  #leftOut(ns, id) {
    return this.floor !== null && id <= (this.floor.get(ns) ?? '') && !this.checkpoints.has(json([ns, id]));
  }

  apply(m) {
    // (a state record holds what is before its first part: cut by another record, it is none)
    if (m.k !== 'state part') this.parts.delete('state');
    if (m.k === 'part' || m.k === 'state part') {
      const id = m.k === 'part' ? m.r : 'state';
      const got = m.n === 0 ? [] : (this.parts.get(id) ?? []);
      got.push(m.text);
      this.parts.set(id, got);
      if (got.length < m.of) return;
      this.parts.delete(id);
      this.apply(JSON.parse(got.join('')));
    } else if (m.k === 'state') {
      this.#load(m);
    } else if (m.k === 'put') {
      for (const [channel, version, ...value] of m.blobs) this.blobs.set(json([m.ns, channel, version]), value);
      // (model rule `floor`: its writes may be among what the state record left out)
      if (this.#leftOut(m.ns, m.id)) return;
      const { ns, id, checkpoint, metadata, parent } = m;
      this.checkpoints.set(json([ns, id]), { ns, id, checkpoint, metadata, parent });
    } else if (m.k === 'writes' && !this.#leftOut(m.ns, m.id)) {
      for (const [idx, channel, ...value] of m.writes) this.#write(m.ns, m.id, { task: m.task, idx, channel, value, path: m.path });
    }
  }

  #write(ns, id, w) {
    const key = json([ns, id]);
    if (!this.writes.has(key)) this.writes.set(key, new Map());
    const [held, by] = [this.writes.get(key), json([w.task, w.idx])];
    // (an ordinary write keeps its first value; an error, an interrupt and the like, whose index
    // is below 0, its last)
    if (w.idx < 0 || !held.has(by)) held.set(by, w);
  }

  /** The keys of each namespace's latest checkpoint, and of the ancestors whose writes a channel
   *  stored as deltas is rebuilt from, down to its last whole value: each with its checkpoint. */
  async #kept(serde) {
    const kept = new Map();
    for (const ns of new Set([...this.checkpoints.values()].map((c) => c.ns))) {
      let deltas;
      for (let c = this.checkpoints.get(json([ns, this.latest(ns)])); c; ) {
        const checkpoint = await loads(serde, c.checkpoint);
        kept.set(json([ns, c.id]), checkpoint);
        deltas ??= Object.keys((await loads(serde, c.metadata))?.counters_since_delta_snapshot ?? {});
        const whole = (d) => (this.blobs.get(json([ns, d, checkpoint.channel_versions[d]])) ?? EMPTY)[0] !== 'empty';
        deltas = deltas.filter((d) => !whole(d));
        c = deltas.length ? this.checkpoints.get(json([ns, c.parent])) : undefined;
      }
    }
    return kept;
  }

  /** The state record of it: the latest checkpoints (`#kept`), and what came for checkpoints that
   *  have not (model rules `keep_early`, `keep_parts`). */
  async record(serde) {
    const floor = new Map();
    for (const { ns } of this.checkpoints.values()) if (!floor.has(ns)) floor.set(ns, this.latest(ns));
    const [checkpoints, blobs, writes] = [[], new Map(), []];
    const kept = await this.#kept(serde);
    for (const [key, { channel_versions }] of kept) {
      const { ns, id, checkpoint, metadata, parent } = this.checkpoints.get(key);
      checkpoints.push([ns, id, checkpoint, metadata, parent]);
      for (const [channel, version] of Object.entries(channel_versions)) {
        const value = this.blobs.get(json([ns, channel, version])) ?? (this.floor === null ? EMPTY : undefined);
        if (value) blobs.set(json([ns, channel, version]), [ns, channel, version, ...value]);
      }
    }
    for (const [key, held] of this.writes) {
      const [ns, id] = JSON.parse(key);
      if (!kept.has(key) && id <= (floor.get(ns) ?? '')) continue;
      for (const w of held.values()) writes.push([ns, id, w.idx, w.task, w.channel, w.value, w.path]);
    }
    return { k: 'state', floor: Object.fromEntries(floor), checkpoints, blobs: [...blobs.values()], writes, parts: Object.fromEntries(this.parts) };
  }

  #load(m) {
    this.floor = new Map(Object.entries(m.floor));
    this.parts = new Map(Object.entries(m.parts));
    this.checkpoints = new Map(m.checkpoints.map(([ns, id, checkpoint, metadata, parent]) => [json([ns, id]), { ns, id, checkpoint, metadata, parent }]));
    this.blobs = new Map(m.blobs.map(([ns, channel, version, ...value]) => [json([ns, channel, version]), value]));
    this.writes = new Map();
    for (const [ns, id, idx, task, channel, value, path] of m.writes) this.#write(ns, id, { task, idx, channel, value, path });
  }
}

/** The reads of a saver, from the state of one thread. `Unknown`: it does not say. */
class View extends BaseCheckpointSaver {
  constructor(state, thread, serde) {
    super(serde);
    Object.assign(this, { state, thread });
  }

  async #values(ns, checkpoint) {
    const values = {};
    for (const [channel, version] of Object.entries(checkpoint.channel_versions)) {
      const blob = this.state.blobs.get(json([ns, channel, version]));
      if (!blob && this.state.floor !== null) throw new Unknown();
      if (blob && blob[0] !== 'empty') values[channel] = await loads(this.serde, blob);
    }
    return values;
  }

  async #writes(ns, id) {
    const writes = [...(this.state.writes.get(json([ns, id]))?.values() ?? [])];
    writes.sort((a, b) => compareWritesSortKeys([a.path, a.task, a.idx], [b.path, b.task, b.idx]));
    return Promise.all(writes.map(async (w) => [w.task, w.channel, await loads(this.serde, w.value)]));
  }

  async #tuple({ ns, id, checkpoint: typed, metadata, parent }) {
    const checkpoint = await loads(this.serde, typed);
    checkpoint.channel_values = await this.#values(ns, checkpoint);
    if (checkpoint.v < 4 && parent) {
      // (as LangGraph's savers do: before version 4, sends were writes of the parent alone)
      if (this.state.floor !== null) throw new Unknown();
      const sends = (await this.#writes(ns, parent)).filter(([, channel]) => channel === TASKS);
      checkpoint.channel_values[TASKS] = sends.map(([, , value]) => value);
      const versions = Object.values(checkpoint.channel_versions);
      checkpoint.channel_versions[TASKS] = versions.length ? maxChannelVersion(...versions) : this.getNextVersion(undefined);
    }
    return {
      config: at(this.thread, ns, id),
      checkpoint,
      metadata: await loads(this.serde, metadata),
      pendingWrites: await this.#writes(ns, id),
      ...(parent && { parentConfig: at(this.thread, ns, parent) }),
    };
  }

  async getTuple(config) {
    const ns = config.configurable?.checkpoint_ns ?? '';
    const asked = getCheckpointId(config);
    const c = this.state.checkpoints.get(json([ns, asked || this.state.latest(ns)]));
    if (!c && asked && this.state.floor !== null) throw new Unknown();
    return c && this.#tuple(c);
  }

  async *list(config, { before, limit = Infinity, filter = {} } = {}) {
    if (this.state.floor !== null) throw new Unknown();
    const { checkpoint_ns: ns, checkpoint_id: id } = config.configurable ?? {};
    const until = before?.configurable?.checkpoint_id;
    const all = [...this.state.checkpoints.values()].filter((c) => (ns === undefined || c.ns === ns) && (!id || c.id === id) && (!until || c.id < until));
    const spaces = [...new Set(all.map((c) => c.ns))];
    all.sort((a, b) => spaces.indexOf(a.ns) - spaces.indexOf(b.ns) || (a.id < b.id ? 1 : -1));
    for (const c of all) {
      const metadata = await loads(this.serde, c.metadata);
      if (!Object.entries(filter).every(([k, v]) => metadata[k] === v)) continue;
      if (limit-- <= 0) return;
      yield await this.#tuple(c);
    }
  }
}

/** A thread's stream, and its state as this process read it. */
class Thread {
  #stream;
  #id;
  #queue = Promise.resolve();
  #state;
  /** where the state ends (undefined: not read, or there is no stream), and how many messages in */
  #end;
  #count;
  /** the stream's own id, in each of its messages, and its last message's */
  #birth;
  #last;
  /** the producer of the last batch of this thread's read that had one, and the seq of its next
   *  (model rule `producer`) */
  #producer;
  /** the numbers of the latest whole state record's first message, and of one begun since */
  #from;
  #starts;
  /** the bytes since that record, and when the next is due */
  #grown;
  #due;

  constructor(stream, id) {
    this.#stream = stream;
    this.#id = id;
    this.#forget();
  }

  /** Runs `op` after the calls before it: one at a time, in their order. */
  next(op) {
    const done = this.#queue.then(op);
    this.#queue = done.catch(() => {});
    return done;
  }

  #forget() {
    this.#state = new State();
    this.#end = this.#birth = this.#last = this.#from = this.#producer = undefined;
    [this.#count, this.#grown, this.#due] = [0, 0, SIZES.every];
  }

  #apply(m, bytes = size(m)) {
    if (m.k === 'state' || (m.k === 'state part' && m.n === 0)) this.#starts = this.#count;
    this.#state.apply(m);
    [this.#birth, this.#last] = [m.b, m.i];
    // (of this thread's own, since another's last: a copy is a fork, which holds its source's
    // records but knows none of its producers, the thread's before a delete among them; a
    // record that does not say its thread is an older release's, which had none)
    if (m.t !== undefined && m.t !== this.#id) this.#producer = undefined;
    else if (m.p) this.#producer = [m.p[0], m.p[1] + 1];
    this.#count++;
    this.#grown += bytes;
    if (m.k === 'state' || (m.k === 'state part' && m.n === m.of - 1 && !this.#state.parts.has('state'))) {
      [this.#from, this.#grown, this.#due] = [this.#starts, 0, SIZES.every];
    }
  }

  /** Reads the thread from its latest state record, or all of it: the ids it read. */
  async #open(whole = false) {
    this.#forget();
    let got;
    try {
      got = await this.#stream.read('last=1');
      const from = got.messages[0]?.s;
      // (one that has no state record, from its start)
      if (got.messages.length) got = await this.#stream.readOn(whole || from === undefined ? 'message=0' : `message=${from}`);
    } catch (e) {
      if (e.status === 404) return new Set();
      throw e;
    }
    this.#count = got.first;
    for (const m of got.messages) {
      if (whole && m.k.startsWith('state')) this.#skip(m);
      else this.#apply(m);
    }
    this.#end = got.next;
    return new Set(got.messages.map((m) => m.i));
  }

  /** A state record met by a read of the whole thread, whose records say all it does. */
  #skip(m) {
    const kept = this.#state;
    this.#state = new State();
    if (m.k === 'state part' && kept.parts.has('state')) this.#state.parts.set('state', kept.parts.get('state'));
    this.#apply(m, 0);
    const part = m.k === 'state part' && this.#state.parts.get('state');
    kept.parts.delete('state');
    if (part) kept.parts.set('state', part);
    this.#state = kept;
  }

  /** Reads what the thread's stream holds past the state held: the ids of what it read. */
  async #sync() {
    if (this.#end === undefined || !this.#count) return this.#open();
    let got;
    try {
      // (from the last message held: a stream deleted and created again has another there)
      got = await this.#stream.readOn(`message=${this.#count - 1}`);
    } catch (e) {
      if ([400, 404, 410].includes(e.status)) return this.#open();
      throw e;
    }
    if (got.messages[0]?.i !== this.#last) return this.#open();
    for (const m of got.messages.slice(1)) this.#apply(m);
    this.#end = got.next;
    return new Set(got.messages.map((m) => m.i));
  }

  /** What `op` says of the thread as it is now. */
  async ask(op, serde) {
    await this.#sync();
    try {
      return await op(new View(this.#state, this.#id, serde));
    } catch (e) {
      if (!(e instanceof Unknown)) throw e;
    }
    await this.#open(true);
    return op(new View(this.#state, this.#id, serde));
  }

  #messages(record, k = 'part') {
    const [text, r, texts] = [json(record), crypto.randomUUID(), []];
    if (text.length <= SIZES.part) return [{ ...record, i: r }];
    for (let from = 0; from < text.length; ) {
      let to = from + SIZES.part;
      // (none ends within a surrogate pair)
      if (/[\ud800-\udbff]/.test(text[to - 1])) to--;
      texts.push(text.slice(from, to));
      from = to;
    }
    return texts.map((t, n) => ({ k, i: `${r}.${n}`, r, n, of: texts.length, text: t }));
  }

  #bodies(messages) {
    const bodies = [[]];
    let sum = 0;
    for (const m of messages) {
      // (its stream's id and the like go with it)
      const more = size(m) + 256;
      if (bodies.at(-1).length && sum + more > SIZES.body) {
        bodies.push([]);
        sum = 0;
      }
      bodies.at(-1).push(m);
      sum += more;
    }
    return bodies;
  }

  /** Stores `messages` where the state held ends, or `Moved`. As the batch of the producer of
   *  the last one read (`p`), or of a new one: a stream deleted and created again since does not
   *  know it, and refuses it though it ends where the state held does, as its offsets start
   *  again (model rule `producer`). */
  async #post(messages) {
    const b = this.#birth ?? crypto.randomUUID();
    const p = this.#producer ?? [crypto.randomUUID(), 0];
    // (`t`: the thread's id, which a listing of every thread reads)
    const sent = messages.map((m) => ({ ...m, t: this.#id, b, s: this.#from, p }));
    this.#end = await this.#stream.append(json(sent), { expected: this.#end, producer: p });
    for (const m of sent) this.#apply(m);
  }

  /** Writes a state record if one is due. Refused, another process's records came, and the next
   *  append tries again (model rule `expect`). */
  async #checkpoint(serde) {
    if (this.#grown < this.#due) return;
    const messages = this.#messages(await this.#state.record(serde), 'state part');
    this.#due = Math.max(SIZES.every, SIZES.ratio * messages.reduce((sum, m) => sum + size(m), 0));
    if (this.#grown < this.#due) return;
    try {
      for (const body of this.#bodies(messages)) await this.#post(body);
    } catch (e) {
      if (!(e instanceof Moved)) throw e;
    }
  }

  /** Stores `record` after all the thread holds, once. `judge` refuses it (it rejects) from the
   *  state it goes after, as often as that changes (model rules `judge_again`, `judge_rest`). */
  async commit(record, serde, judge = () => {}) {
    const bodies = this.#bodies(this.#messages(record));
    for (let n = 0; n < bodies.length; ) {
      if (this.#end === undefined) await this.#open();
      await judge(this.#state);
      if (this.#end === undefined) {
        await this.#stream.create();
        await this.#open();
        continue;
      }
      const [end, birth] = [this.#end, this.#birth];
      try {
        await this.#checkpoint(serde);
        await this.#post(bodies[n]);
        n++;
      } catch (e) {
        if (e instanceof Moved) {
          // (model rule `by_id`: moved by this append itself, whose answer was lost)
          if ((await this.#sync()).has(bodies[n][0].i)) n++;
          // (deleted since, and created again: what of the record was in it is gone)
          else if (this.#birth !== birth) n = 0;
          else if (this.#end === end) throw e;
        } else if (e.status === 404) {
          // (deleted since: the record begins the thread again)
          this.#forget();
          n = 0;
        } else throw e;
      }
    }
  }

  async delete() {
    await this.#stream.delete();
    this.#forget();
  }
}

/** See langgraph.d.ts. */
export class Leader0Saver extends BaseCheckpointSaver {
  #leader0;
  #prefix;
  #exclusive;
  #most;
  #threads = new Map();

  constructor(leader0, { prefix = 'langgraph', exclusive = false, serde, threads = 64 } = {}) {
    super(serde);
    this.#leader0 = leader0;
    this.#prefix = prefix.replace(/^\/+|\/+$/g, '');
    this.#exclusive = exclusive;
    this.#most = threads;
  }

  #thread(config) {
    if (config.configurable?.thread_id === undefined) throw new Error('a checkpointer needs a "thread_id" in the config\'s "configurable"');
    const id = String(config.configurable.thread_id);
    // (its id as a part of a stream's name, or its id's hash)
    const name = id.length < 64 && /^[\w-][\w.-]*$/.test(id) ? id : createHash('sha256').update(id).digest('hex');
    const t = this.#threads.get(id) ?? new Thread(new DurableStream(this.#leader0, `${this.#prefix}/${name}`), id);
    // (the last used is last)
    this.#threads.delete(id);
    this.#threads.set(id, t);
    if (this.#threads.size > Math.max(this.#most, 1)) this.#threads.delete(this.#threads.keys().next().value);
    return t;
  }

  /** The ids of the threads there are. */
  async #all() {
    const names = new Set();
    for (let after; ; ) {
      const { streams, more } = await this.#leader0.list({ after });
      // (the names come with the key's prefix, a thread's is one part after ours)
      for (const name of streams) {
        const [last] = name.split('/').slice(-1);
        if (`/${name}`.endsWith(`/${this.#prefix}/${last}`)) names.add(`${this.#prefix}/${last}`);
      }
      if (!more) break;
      after = streams.at(-1);
    }
    const ids = [];
    for (const name of [...names].sort()) {
      const got = await new DurableStream(this.#leader0, name).read('last=1').catch((e) => {
        if (e.status !== 404) throw e;
      });
      if (got?.messages.length) ids.push(got.messages[0].t);
    }
    return ids;
  }

  /** A count, and a fraction by chance: two runs that go on from one checkpoint give a channel
   *  versions of their own, and so values of their own. */
  getNextVersion(current) {
    return Math.floor(current ?? 0) + 1 + Math.random();
  }

  #ask(config, op) {
    const t = this.#thread(config);
    return t.next(() => t.ask(op, this.serde));
  }

  async getTuple(config) {
    return config.configurable?.thread_id === undefined ? undefined : this.#ask(config, (v) => v.getTuple(config));
  }

  async getDeltaChannelHistory(options) {
    return this.#ask(options.config, (v) => v.getDeltaChannelHistory(options));
  }

  async *list(config, options = {}) {
    const one = config.configurable?.thread_id;
    let { limit = Infinity } = options;
    for (const thread_id of one === undefined ? await this.#all() : [one]) {
      if (limit <= 0) return;
      const got = await this.#ask({ configurable: { thread_id } }, async (v) => {
        const all = [];
        for await (const c of v.list(config, { ...options, limit })) all.push(c);
        return all;
      });
      limit -= got.length;
      yield* got;
    }
  }

  /** Stores the record `made` comes to, in the order of the calls, not of when each is made. */
  async #commit(config, made, judge) {
    const t = this.#thread(config);
    made.catch(() => {}); // (it is awaited below, after the calls before this one)
    await t.next(async () => t.commit(await made, this.serde, judge));
  }

  async put(config, checkpoint, metadata, newVersions) {
    const { thread_id, checkpoint_ns: ns = '', checkpoint_id: parent } = config.configurable ?? {};
    const { channel_values: values, ...rest } = copyCheckpoint(checkpoint);
    const { id } = rest;
    const blob = async ([channel, version]) => [channel, version, ...(values[channel] === undefined ? EMPTY : await dumps(this.serde, values[channel]))];
    const made = async () => {
      const [typed, meta, ...blobs] = await Promise.all([dumps(this.serde, rest), dumps(this.serde, metadata), ...Object.entries(newVersions).map(blob)]);
      return { k: 'put', ns, id, parent: parent || null, checkpoint: typed, metadata: meta, blobs };
    };
    await this.#commit(config, made(), async (state) => {
      const latest = this.#exclusive ? state.latest(ns) : id;
      if (latest === id) return;
      let why = `thread ${thread_id} went on to checkpoint ${latest} from ${parent || 'its start'}, in another run`;
      // (model rule `newer`)
      if (id < latest) why = `checkpoint ${id} is older than the thread's latest, ${latest}: this machine's clock is behind`;
      else if (latest === (parent || undefined) || metadata.source === 'fork' || (await this.#begins(state, ns, metadata.parents?.['']))) return;
      throw new CheckpointConflict(409, why, 'conflict');
    });
    return at(thread_id, ns, id);
  }

  /** Whether a subgraph's checkpoint is its first within `root`, the thread's latest: it may go on
   *  from an older one of its namespace, when `root` is a replay's. */
  async #begins(state, ns, root) {
    const latest = state.checkpoints.get(json([ns, state.latest(ns)]));
    return ns !== '' && !!root && !!latest && state.latest('') === root && (await loads(this.serde, latest.metadata)).parents?.[''] !== root;
  }

  async putWrites(config, writes, taskId, taskPath = '') {
    const { checkpoint_ns: ns = '', checkpoint_id: id } = config.configurable ?? {};
    if (id === undefined) throw new Error('writes need the "checkpoint_id" they are of in the config\'s "configurable"');
    const made = async () => ({
      k: 'writes',
      ns,
      id,
      task: taskId,
      path: taskPath,
      writes: await Promise.all(writes.map(async ([channel, value], n) => [WRITES_IDX_MAP[channel] ?? n, channel, ...(await dumps(this.serde, value))])),
    });
    await this.#commit(config, made());
  }

  async deleteThread(threadId) {
    const t = this.#thread({ configurable: { thread_id: threadId } });
    await t.next(() => t.delete());
  }
}
