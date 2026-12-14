// When a failed start's save of a restored harness is marked as the restored
// backup. Real backup directories on disk, laid out as a harness backup root holds them (runner/pi-sessions/<digest>/),
// read by the same functions the release checkpoint calls. The binding side is in
// packages/db/src/pi-history-restore-binding.test.ts.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { restoredHarnessClaim, restoredHarnessMarker } from "./native-restored-harness-marker.js";

const roots: string[] = [];
afterEach(async () => { while (roots.length) await rm(roots.pop()!, { recursive: true, force: true }); });

const session = `issue:${randomUUID()}`, manifestSha256 = `sha256:${"b".repeat(64)}`;
const identity = { providerSessionId: "pi-1", providerBackendSessionId: null, providerSessionIdentity: { threadId: "t-1" } };
const piIdentity = JSON.stringify({ sessionId: "01a2", model: "paperclip/gpt", cwd: "/w", layout: "pi_history_v1" });
const settle = JSON.stringify({ v: 1, runId: randomUUID(), part: 15, sessionId: "01a2", receiptVersionId: "v",
  end: 133440, throughSha256: "d".repeat(64), leafId: "x1" });

/** A backup root with the runner's Pi session files (and a runner state, which a reconcile changes). */
async function backupRoot(files: { identity?: string; settle?: string | null; runnerState: string }) {
  const root = await mkdtemp(join(tmpdir(), "restored-harness-")); roots.push(root);
  const pi = join(root, "runner", "pi-sessions", createHash("sha256").update(session).digest("hex"));
  await mkdir(pi, { recursive: true });
  await writeFile(join(root, "runner", "runner-state.json"), files.runnerState);
  await writeFile(join(pi, "identity.json"), files.identity ?? piIdentity);
  if (files.settle !== null) await writeFile(join(pi, "pi-history-settle.json"), files.settle ?? settle);
  return root;
}
const restored = async () => restoredHarnessClaim({ backupRoot: await backupRoot({ runnerState: '{"nextSourceSeq":12}' }),
  manifestSha256, providerSessionIdentity: identity, normalizedSessionId: session });
const marker = async (claim: Awaited<ReturnType<typeof restored>> | undefined, saved: Parameters<typeof backupRoot>[0],
  opts: { opened?: boolean; savedIdentity?: unknown } = {}) => restoredHarnessMarker({ restored: claim,
  providerSessionOpened: opts.opened ?? false, savedRoot: await backupRoot(saved),
  savedProviderSessionIdentity: opts.savedIdentity ?? identity, normalizedSessionId: session });

describe("the marker of a failed start's save of a restored harness", () => {
  it("names the restored backup when no provider session opened and identity, Pi identity and settle claim are unchanged", async () => {
    // The runner state moved on (a reconciled event): that alone does not change the conversation.
    expect(await marker(await restored(), { runnerState: '{"nextSourceSeq":13}' })).toBe(manifestSha256);
  });

  it("is absent when a provider session opened in this invocation", async () => {
    expect(await marker(await restored(), { runnerState: '{"nextSourceSeq":13}' }, { opened: true })).toBeUndefined();
  });

  it("is absent when the provider session identity, the Pi identity or the settle claim differs", async () => {
    const claim = await restored();
    expect(await marker(claim, { runnerState: "{}" }, { savedIdentity: { ...identity, providerSessionId: "pi-2" } })).toBeUndefined();
    expect(await marker(claim, { runnerState: "{}", identity: piIdentity.replace("gpt", "other") })).toBeUndefined();
    expect(await marker(claim, { runnerState: "{}", settle: settle.replace("133440", "133441") })).toBeUndefined();
    expect(await marker(claim, { runnerState: "{}", settle: null })).toBeUndefined();
  });

  it("is absent without a failover restore, or when the restored backup had no settle claim", async () => {
    expect(await marker(undefined, { runnerState: "{}" })).toBeUndefined();
    const noClaim = await restoredHarnessClaim({ backupRoot: await backupRoot({ runnerState: "{}", settle: null }),
      manifestSha256, providerSessionIdentity: identity, normalizedSessionId: session });
    expect(await marker(noClaim, { runnerState: "{}", settle: null })).toBeUndefined();
  });
});
