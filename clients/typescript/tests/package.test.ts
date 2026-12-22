// The package's name, as a user installs it: `npm install @aperiodic-io/leader0-client`, the name
// every SDK has (release.yml publishes it), at the release's version.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

test("the package is @aperiodic-io/leader0-client", () => {
  const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")) as {
    name: string;
  };
  const lock = JSON.parse(readFileSync(new URL("../package-lock.json", import.meta.url), "utf8")) as {
    name: string;
    packages: Record<string, { name?: string }>;
  };
  assert.equal(pkg.name, "@aperiodic-io/leader0-client");
  assert.equal(lock.name, pkg.name);
  assert.equal(lock.packages[""]?.name, pkg.name);
});

test("the gateway client and resumable streams are subpaths of the one package", async () => {
  const gateway = await import("@aperiodic-io/leader0-client/gateway");
  const resumable = await import("@aperiodic-io/leader0-client/resumable-stream");
  for (const name of ["Leader0", "ForkRefused", "inbox", "session", "controlEvent"]) assert.ok(name in gateway, name);
  assert.ok(resumable.createResumableStreamContext);
});
