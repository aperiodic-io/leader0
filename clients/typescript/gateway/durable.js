// A JSON stream of the gateway's Durable Streams door (docs/DURABLE-STREAMS.md): what the stores and
// savers built on one share. A program that keeps its state in a stream appends where it read the
// stream to end (`expected`), and is refused (`Moved`) if another appended since.
import { Leader0Error } from './index.js';

/** The stream ends elsewhere than the append expected: nothing was stored. */
export class Moved extends Leader0Error {}

/** The stream `name`, under the key's first prefix. Each request is sent again after no answer,
 *  429, 502 and 503, for `waitMs` at most; a delete after 429 alone, or it could delete what
 *  another process has begun there since. */
export class DurableStream {
  #leader0;
  #at;
  #waitMs;

  constructor(leader0, name, waitMs = 45_000) {
    this.#leader0 = leader0;
    this.#at = `/v1/stream/${name.split('/').map(encodeURIComponent).join('/')}`;
    this.#waitMs = waitMs;
  }

  /** What a read answers: its messages, the offset after them (`next`) and whether the stream
   *  ended there (`end`), and the first one's number, if they were asked for by number. */
  #ask(method, { query = '', body, headers, deadline = AbortSignal.timeout(this.#waitMs) } = {}) {
    return this.#leader0._ask(method, this.#at + query, body, { 'content-type': 'application/json', ...headers }, deadline, async (res) => ({
      messages: JSON.parse((await res.text()) || '[]'),
      next: res.headers.get('stream-next-offset'),
      end: res.headers.get('stream-up-to-date') === 'true',
      first: Number(res.headers.get('stream-message') ?? 0),
    }));
  }

  /** Creates it, or finds it there. */
  async create(deadline) {
    await this.#ask('PUT', { deadline });
  }

  /** Appends the JSON array `body`, all of its messages or none: where the stream ends then.
   *  `expected`: only if it ends there, else `Moved`. */
  async append(body, { expected, headers, deadline } = {}) {
    const at = expected === undefined ? {} : { 'stream-expected-offset': expected };
    try {
      return (await this.#ask('POST', { body, headers: { ...headers, ...at }, deadline })).next;
    } catch (e) {
      if (expected !== undefined && e.status === 409) throw new Moved(409, e.message, e.code);
      throw e;
    }
  }

  /** About a MiB of messages from `at`: `offset=<offset>`, `message=<number>` or `last=<n>`. */
  read(at = 'offset=-1') {
    return this.#ask('GET', { query: `?${at}` });
  }

  /** All of them from `at` to the stream's end. */
  async readOn(at = 'offset=-1') {
    const got = await this.read(at);
    while (!got.end) {
      const { messages, next, end } = await this.read(`offset=${got.next}`);
      for (const m of messages) got.messages.push(m);
      Object.assign(got, { next, end });
    }
    return got;
  }

  /** Deletes it, if it is there. */
  async delete() {
    try {
      await this.#ask('DELETE');
    } catch (e) {
      if (e.status !== 404) throw e;
    }
  }
}
