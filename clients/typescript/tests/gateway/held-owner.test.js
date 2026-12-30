// What an owner a process still holds may do once its stream is deleted and another process
// created it again: a journal and a resumable stream, against a Community node and the gateway as
// real processes (community.js). A stream deleted and written again starts its sequence numbers
// again, so the end a process read of the one deleted may be where the new one ends: its append
// must be refused, and what the other process was told is stored must be all the stream holds.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Fenced, Leader0 } from '../../gateway/index.js';
import { createResumableStreamContext } from '../../gateway/resumable-stream.js';
import { community, live } from './community.js';

const all = async (stream) => {
  let text = '';
  for await (const chunk of stream) text += chunk;
  return text;
};

test("a journal held across a delete and another's claim is refused, and the other's steps are kept", live, async (t) => {
  const { url, key } = await community(t);
  const [one, two] = [new Leader0({ url, key, backoffMs: 20 }), new Leader0({ url, key, backoffMs: 20 })];
  const a = await one.journal('acme/journal-1');
  assert.equal(await a.step('s1', async () => 'a1'), 'a1');
  await one.delete('acme/journal-1');
  const b = await two.journal('acme/journal-1');
  assert.equal(await b.step('s5', async () => 'b5'), 'b5');
  // (fenced by the other's claim, which the delete's epoch floor let in)
  await assert.rejects(a.step('s2', async () => 'a2'), Fenced);
  const again = await new Leader0({ url, key, backoffMs: 20 }).journal('acme/journal-1');
  assert.equal(await again.step('s5', async () => 'run again'), 'b5');
  assert.equal(await again.step('s1', async () => 'not recorded'), 'not recorded');
  assert.equal(await again.step('s2', async () => 'not recorded'), 'not recorded');
});

test("a resumable stream's producer held across a delete and another's start is refused, and the other's stream is kept", live, async (t) => {
  const { url, key } = await community(t);
  const ctx = (leader0) => createResumableStreamContext({ leader0, keyPrefix: 'acme/chat', idleMs: 5000 });
  const [a, b] = [ctx(new Leader0({ url, key, backoffMs: 20 })), ctx(new Leader0({ url, key, backoffMs: 20 }))];
  let push;
  const source = new ReadableStream({ start: (c) => void (push = c) });
  const reader = (await a.createNewResumableStream('r1', () => source)).getReader();
  push.enqueue('a1');
  assert.equal((await reader.read()).value, 'a1');
  await new Leader0({ url, key }).delete('acme/chat/r1');
  const made = () => new ReadableStream({ start: (c) => (c.enqueue('b1'), c.enqueue('b2'), c.close()) });
  assert.equal(await all(await b.createNewResumableStream('r1', made)), 'b1b2');
  // (the producer of the deleted one appends what it has, and ends it: fenced, it stops and
  // appends no stop event of its own, which would end the other's stream)
  push.enqueue('a2');
  push.close();
  await new Promise((ok) => setTimeout(ok, 500));
  reader.cancel().catch(() => {});
  assert.equal(await b.resumeExistingStream('r1', 0), null);
  const events = [];
  for (let cursor = ''; ; ) {
    const page = await new Leader0({ url, key }).read('acme/chat/r1', { cursor });
    if (!page.events.length) break;
    for (const e of page.events) events.push(new TextDecoder().decode(e.body));
    cursor = page.cursor;
  }
  assert.deepEqual(events, ['{"chunk":""}', '{"chunk":"b1"}', '{"chunk":"b2"}', '{"done":true}']);
});
