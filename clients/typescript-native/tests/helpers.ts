// Test helpers: hex both ways.
export function fromHex(h: string): Uint8Array {
  const out = new Uint8Array(h.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(h.slice(2 * i, 2 * i + 2), 16);
  return out;
}

export function toHex(b: Uint8Array): string {
  let s = "";
  for (const x of b) s += x.toString(16).padStart(2, "0");
  return s;
}

/** clients/: the corpus and the conformance files ($LEADER0_CLIENTS where the tests run from a copy, as under Stryker). */
export const clientsDir: URL = process.env.LEADER0_CLIENTS
  ? new URL(`file://${process.env.LEADER0_CLIENTS.replace(/\/?$/, "/")}`)
  : new URL("../../", import.meta.url);
