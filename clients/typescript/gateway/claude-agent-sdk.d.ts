import type { Leader0 } from './index.js';

/** A Claude Agent SDK's `SessionKey`. */
interface Key {
  projectKey: string;
  sessionId: string;
  subpath?: string;
}
/** A Claude Agent SDK's `SessionStoreEntry`: a line of a transcript. */
interface Entry {
  type: string;
  uuid?: string;
  timestamp?: string;
  [k: string]: unknown;
}

/** A Claude Agent SDK session store (`options.sessionStore`): a session begun on one machine is
 *  resumed on another. The Python SDK's `Leader0SessionStore` reads and writes the same streams.
 *
 *  A batch the SDK gives again after a failure is stored once. The SDK drops a batch after three
 *  failures (it says so: a `mirror_error` message): one whose outcome is not known is settled
 *  before the next, and one never sent is lost to the store.
 *
 *  Route a store's readers and writers to one gateway where you can: a second one takes each stream
 *  over, and may make an append fail (503), which is then tried again. Its streams are of a class
 *  with no retention (docs/CLAUDE-AGENT-SDK.md): `delete` a session instead, and not while an
 *  agent writes to it. There is no `listSessionSummaries`: a listing reads the project's whole
 *  index, and the SDK then loads each session. */
export class Leader0SessionStore {
  /** `leader0`: the client, whose key reads and writes its first prefix. `prefix`: what the
   *  streams' names start with after it (`claude`). `appendMs`: how long an append is tried
   *  (18 s), and any one request. The SDK tries an append three times, and holds a turn's result
   *  until then. */
  constructor(leader0: Leader0, options?: { prefix?: string; appendMs?: number });
  /** Appends to one transcript are stored in the order of the calls, but for one that failed: it
   *  goes after those that were waiting behind it. */
  append(key: Key, entries: Entry[]): Promise<void>;
  load(key: Key): Promise<Entry[] | null>;
  /** Those the project's index names, the newest first, from the newest that holds an entry: it
   *  loads that one. */
  listSessions(projectKey: string): Promise<{ sessionId: string; mtime: number }[]>;
  listSubkeys(key: { projectKey: string; sessionId: string }): Promise<string[]>;
  delete(key: Key): Promise<void>;
}
