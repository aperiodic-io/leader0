// A Claude Agent SDK session store (`SessionStore`) on Leader0: a session begun on one machine is
// resumed on another. The Python SDK's (leader0_client.claude_agent_sdk) reads and writes the same
// streams: a transcript is a stream (the main one, and one a subagent), and a project has another,
// its index, which says which sessions there are and which was written last. They are JSON streams
// of the gateway's Durable Streams door, under the key's first prefix: `<prefix>/<project>` is the
// index and `<prefix>/<project>/<session>[/<subpath>]` a transcript. Model:
// crates/models/src/session_store.rs. Tested with @anthropic-ai/claude-agent-sdk 0.3.356.
import { createHash } from 'node:crypto';

// The door takes about 3.75 MiB a request: an entry over `PART` characters goes in parts, each at
// most three times that in bytes, and a request ends before `BODY` bytes or at `MESSAGES`.
const [PART, BODY, MESSAGES] = [1 << 20, 3 << 20, 1000];

// What the door says (400) to a producer that a stream does not know, past its first batch.
const UNKNOWN = 'Producer-Seq 0';

/** A key's part as a part of a stream's name (at most 255 bytes, no `..`): itself, or its hash. */
const part = (name) =>
  name.length < 64 && /^[\w-][\w.-]*$/.test(name) ? name : createHash('sha256').update(name).digest('hex');

/** The text in parts of at most `PART` characters, none ending within a surrogate pair. */
function cut(text) {
  const parts = [];
  for (let at = 0; at < text.length; ) {
    let end = at + PART;
    if (/[\ud800-\udbff]/.test(text[end - 1])) end--;
    parts.push(text.slice(at, end));
    at = end;
  }
  return parts;
}

/** The requests that store `entries`: JSON arrays of messages, a message an entry (an object) or
 *  a part of one (`[id, parts, text]`: the parts' texts, joined, are the entry's JSON). */
function bodies(entries) {
  const all = [[]];
  let size = 0;
  for (const e of entries) {
    const text = JSON.stringify(e);
    const parts = cut(text);
    const id = crypto.randomUUID();
    for (const m of parts.length === 1 ? [text] : parts.map((p) => JSON.stringify([id, parts.length, p]))) {
      const bytes = Buffer.byteLength(m) + 1;
      if (all.at(-1).length && (size + bytes > BODY || all.at(-1).length === MESSAGES)) {
        all.push([]);
        size = 0;
      }
      all.at(-1).push(m);
      size += bytes;
    }
  }
  return all.map((b) => `[${b}]`);
}

/** The entries `messages` hold: those with parts missing (their writer died) are none, and one
 *  whose `uuid` came before is a duplicate. */
function entriesOf(messages) {
  const [entries, seen, parts] = [[], new Set(), new Map()];
  for (let m of messages) {
    if (Array.isArray(m)) {
      const [id, of, text] = m;
      const got = [...(parts.get(id) ?? []), text];
      parts.set(id, got);
      if (got.length < of) continue;
      parts.delete(id);
      m = JSON.parse(got.join(''));
    }
    if (typeof m.uuid === 'string') {
      if (seen.has(m.uuid)) continue;
      seen.add(m.uuid);
    }
    entries.push(m);
  }
  return entries;
}

/** The sessions the index's records say there are: when each's main transcript was written last
 *  (`mtime`, undefined: it has none), and its other transcripts' subpaths. A record is a batch's,
 *  `{session, ms}` and `sub` if it is not the main transcript's, or with `gone` a delete's. The
 *  order of the records says which session was written last, and `ms`, its writer's clock, only
 *  how much later than the record before. */
export function fold(records) {
  const sessions = new Map();
  let last = 0;
  for (const { session, sub, ms, gone } of records) {
    if (gone) {
      if (sub === undefined) sessions.delete(session);
      else sessions.get(session)?.subs.delete(sub);
      continue;
    }
    if (!sessions.has(session)) sessions.set(session, { mtime: undefined, subs: new Set() });
    const s = sessions.get(session);
    if (sub === undefined) s.mtime = last = Math.max(last + 1, ms);
    else s.subs.add(sub);
  }
  return sessions;
}

/** See claude-agent-sdk.d.ts. */
export class Leader0SessionStore {
  #leader0;
  #prefix;
  #appendMs;
  /** Each transcript this process appends to: its two producers, the batch given last (`text`),
   *  what of it is not known to be stored (`pending`), and the append under way (`last`). */
  #logs = new Map();

  /** `appendMs`: an append gives up after this long, and so does any one request. The SDK tries
   *  it three times and holds the turn's result until then: together, less than the 60 s it gives
   *  one try, which it cannot cancel. */
  constructor(leader0, { prefix = 'claude', appendMs = 18_000 } = {}) {
    this.#leader0 = leader0;
    this.#prefix = prefix;
    this.#appendMs = appendMs;
  }

  #stream({ projectKey, sessionId, subpath }) {
    return [this.#prefix, ...[projectKey, sessionId, subpath || undefined].filter((p) => p !== undefined).map(part)].join('/');
  }

  /** A request to the Durable Streams door, each safe to send again: its page, of a read. */
  #ask(method, stream, { query = '', body, headers, deadline } = {}) {
    const at = `/v1/stream/${stream.split('/').map(encodeURIComponent).join('/')}${query}`;
    deadline ??= AbortSignal.timeout(this.#appendMs);
    return this.#leader0._ask(method, at, body, { 'content-type': 'application/json', ...headers }, deadline, async (res) => ({
      messages: JSON.parse((await res.text()) || '[]'),
      next: res.headers.get('stream-next-offset'),
      end: res.headers.get('stream-up-to-date') === 'true',
    }));
  }

  /** The stream's messages (none: there is no such stream). */
  async #read(stream) {
    const messages = [];
    for (let offset = '-1'; ; ) {
      let page;
      try {
        page = await this.#ask('GET', stream, { query: `?offset=${offset}` });
      } catch (e) {
        if (e.status === 404) return [];
        throw e;
      }
      for (const m of page.messages) messages.push(m);
      if (page.end) return messages;
      offset = page.next;
    }
  }

  /** A producer of a stream: a batch is stored once however often it is sent, by the sequence
   *  number it goes under (Leader0's batch identity). */
  #producer(stream) {
    let [id, seq] = [];
    const renew = () => ([id, seq] = [crypto.randomUUID(), 0]);
    renew();
    const send = async (body, deadline) => {
      for (let created = false; ; created = true) {
        try {
          const headers = { 'producer-id': id, 'producer-epoch': '0', 'producer-seq': String(seq) };
          await this.#ask('POST', stream, { body, headers, deadline });
          seq++;
          return;
        } catch (e) {
          // (no such stream, or deleted since, and its producers with it; or there again, written
          // by another process: model rule `renew_unknown`)
          if (created || !(e.status === 404 || (e.status === 400 && e.message.includes(UNKNOWN)))) throw e;
        }
        renew();
        await this.#ask('PUT', stream, { deadline });
      }
    };
    return { send, renew };
  }

  async #flush(log, deadline) {
    while (log.pending.length) {
      const [producer, body] = log.pending[0];
      await producer.send(body, deadline);
      log.pending.shift();
    }
    log.text = '';
  }

  /** Sends what is left of a batch the SDK dropped. Refused for good, it is dropped here too: it
   *  would refuse each batch after it. */
  async #settle(log, deadline) {
    try {
      await this.#flush(log, deadline);
    } catch (e) {
      if (![400, 409, 413].includes(e.status)) throw e;
      // (its numbers may be stored: model rule `renew_dropped`)
      for (const [producer] of log.pending) producer.renew();
      log.pending = [];
    }
  }

  async append(key, entries) {
    if (!entries.length) return;
    const [stream, index] = [this.#stream(key), this.#stream({ projectKey: key.projectKey })];
    if (!this.#logs.has(stream)) {
      this.#logs.set(stream, { index: this.#producer(index), entries: this.#producer(stream), text: '', pending: [], last: Promise.resolve() });
    }
    const log = this.#logs.get(stream);
    const text = JSON.stringify(entries);
    const batch = bodies(entries);
    const deadline = AbortSignal.timeout(this.#appendMs);
    // (one at a time, in the order of the calls)
    const stored = log.last.then(async () => {
      // (a batch given again while it is pending is the pending one, model rule `same_batch`;
      // any other goes after what is pending, rule `settle`)
      if (!log.pending.length || log.text !== text) {
        await this.#settle(log, deadline);
        const record = { session: key.sessionId, ms: Date.now(), sub: key.subpath || undefined };
        // (the index first, model rule `index_first`: it names whatever is stored)
        log.pending = [[log.index, JSON.stringify([record])], ...batch.map((b) => [log.entries, b])];
        log.text = text;
      }
      await this.#flush(log, deadline);
    });
    log.last = stored.catch(() => {});
    return stored;
  }

  async load(key) {
    const entries = entriesOf(await this.#read(this.#stream(key)));
    return entries.length ? entries : null;
  }

  async #sessions(projectKey) {
    return fold(await this.#read(this.#stream({ projectKey })));
  }

  async listSessions(projectKey) {
    const sessions = [...(await this.#sessions(projectKey))].filter(([, s]) => s.mtime !== undefined);
    const listed = sessions.map(([sessionId, { mtime }]) => ({ sessionId, mtime })).sort((x, y) => y.mtime - x.mtime);
    // (the SDK's `continue` takes the newest, and starts a new session if it is empty: one whose
    // entries never came, or half deleted, is not the newest)
    while (listed.length && !(await this.load({ projectKey, sessionId: listed[0].sessionId }))) listed.shift();
    return listed;
  }

  async listSubkeys(key) {
    return [...((await this.#sessions(key.projectKey)).get(key.sessionId)?.subs ?? [])];
  }

  async delete({ projectKey, sessionId, subpath }) {
    const sub = subpath || undefined;
    const known = (await this.#sessions(projectKey)).get(sessionId);
    for (const each of sub ? [sub] : [...(known?.subs ?? []), undefined]) {
      const stream = this.#stream({ projectKey, sessionId, subpath: each });
      // (with what is pending, of a transcript the index may not name yet: model rule `delete_drops`)
      for (const name of this.#logs.keys()) {
        if (name === stream || (!sub && name.startsWith(`${this.#stream({ projectKey, sessionId })}/`))) this.#logs.delete(name);
      }
      try {
        await this.#ask('DELETE', stream);
      } catch (e) {
        if (e.status !== 404) throw e;
      }
    }
    // (last, model rule `gone_last`: a delete cut before this is asked again)
    if (known && (!sub || known.subs.has(sub))) {
      await this.#producer(this.#stream({ projectKey })).send(JSON.stringify([{ session: sessionId, gone: true, sub }]));
    }
  }
}
