// The harness's own promise, which the fault scenarios stand on: a node it froze answers nothing.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";

import { freeze } from "./cluster.ts";

test("a frozen process has no thread left running", { skip: !existsSync("/proc/self/task") }, async () => {
  // more busy threads than the machine has cores, so that some wait for one as the signal comes
  const busy = `const { Worker } = require("node:worker_threads");
    let up = 0;
    require("node:os").setPriority(19); // (its threads inherit it: tests beside this one go first)
    for (let i = 0; i < 32; i++) new Worker("for(;;){}", { eval: true }).on("online", () => ++up === 32 && console.log("up"));`;
  const p = spawn(process.execPath, ["-e", busy], { stdio: ["ignore", "pipe", "inherit"] });
  try {
    await once(p.stdout, "data");
    for (let round = 0; round < 20; round++) {
      await freeze(p);
      for (const tid of readdirSync(`/proc/${p.pid}/task`)) {
        const stat = readFileSync(`/proc/${p.pid}/task/${tid}/stat`, "utf8");
        assert.equal(stat[stat.lastIndexOf(")") + 2], "T", `round ${round}, thread ${tid}`);
      }
      p.kill("SIGCONT");
      await new Promise((r) => setTimeout(r, 5));
    }
  } finally {
    p.kill("SIGKILL");
  }
});
