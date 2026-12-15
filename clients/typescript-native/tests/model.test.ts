// Model tests of the client's rules against references (fast-check; FC_SEED replays a run):
// an append's attempts settle as the Pipeline model (crates/models/src/client.rs) says.
import assert from "node:assert/strict";
import { test } from "node:test";

import fc from "fast-check";

import { newTries, settle } from "../src/client.ts";
import { NotSentError, OutcomeUnknownError, RefusedError, TimeoutError } from "../src/index.ts";
import { K } from "../src/wire.ts";

const runs = Number(process.env.FC_RUNS ?? 200);
const params = { numRuns: runs, seed: process.env.FC_SEED ? Number(process.env.FC_SEED) : undefined };

/** An attempt's answer, as the client sees it. */
type Answer = "ok" | "dup" | "conflict" | "rejected" | "unknown" | "lost" | "notsent" | "badack";
const frameOf = (a: Answer) =>
  a === "badack"
    ? { kind: K.Ack, body: Uint8Array.of(0) }
    : { kind: K.Ack, body: Uint8Array.of({ ok: 0, dup: 1, conflict: 2, unknown: 3, rejected: 4 }[a as "ok"], 2, 0, 0, 0, 0, 0, 0, 0, 0) };

test("model: an append's attempts settle as the Pipeline model's `unsure` says", () => {
  const answer = fc.constantFrom<Answer>("ok", "dup", "conflict", "rejected", "unknown", "lost", "notsent", "badack");
  fc.assert(
    fc.property(fc.array(answer, { minLength: 1, maxLength: 8 }), (as) => {
      const t = newTries();
      let out: ReturnType<typeof settle>;
      let k = 0;
      for (; k < as.length; k++) {
        t.attempt++;
        const a = as[k];
        out =
          a === "lost" ? settle(t, undefined, new TimeoutError("lost")) : a === "notsent" ? settle(t, undefined, new NotSentError("no")) : settle(t, frameOf(a), undefined);
        if (out !== undefined) break;
      }
      // the reference: the first answer that settles decides; a refusal after any attempt that
      // may have stored the batch (lost once sent, or Unknown) is unknown
      const settles = as.findIndex((a) => ["ok", "dup", "conflict", "rejected"].includes(a));
      if (settles < 0) {
        assert.equal(out!, undefined);
        assert.equal(t.unknown, as.some((a) => a === "lost" || a === "unknown"));
        return;
      }
      assert.equal(k, settles);
      const unsure = as.slice(0, settles).some((a) => a === "lost" || a === "unknown");
      const a = as[settles];
      if (a === "ok" || a === "dup") assert.equal(out!, null);
      else if (unsure) assert.ok(out! instanceof OutcomeUnknownError);
      else assert.ok(out! instanceof RefusedError);
    }),
    params,
  );
});

