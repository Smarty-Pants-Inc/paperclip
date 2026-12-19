import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { supersedesSavedPiProviderPack } from "./provider-pack-compatibility.js";
import { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { canonicalProviderPackJson, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

// Fork-only: an operator's pack-map change reaches a continuing Pi conversation at
// its next COLD turn when the new pack keeps the saved pack's Pi interface; a reattachment of a live
// Runner keeps the pack it runs. Real files, real authority receipts; nothing is mocked.
const directories: string[] = [];
afterEach(() => { for (const dir of directories.splice(0)) rmSync(dir, { recursive: true, force: true }); });

const binding = { companyId: "company", agentId: "agent", workspaceId: "workspace", sessionId: "session",
  runnerInstanceId: "runner", environmentLeaseId: "lease", remoteCwd: "/workspace", providerDigest: "provider" };
const runnerArtifact = () => ({ version: "0.0.0", digest: "sha256:" + "c".repeat(64) });
type PiPackOverrides = { pi?: string; contract?: string; compat?: number; architecture?: string };
const piPack = (revision: string, overrides: PiPackOverrides = {}) => {
  const payload = { runnerSourceRevision: revision.repeat(40),
    target: { platform: "linux", architecture: overrides.architecture ?? "x64" },
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: overrides.compat ?? 1 },
    contractDigest: overrides.contract ?? "sha256:" + "e".repeat(64),
    pi_rpc: { version: overrides.pi ?? "0.70.2", runtime: { path: "pi/runtime", sha256: "sha256:" + "3".repeat(64) },
      resources: { path: "pi/resources", sha256: "sha256:" + "4".repeat(64) } },
    artifacts: { nodeCommand: { path: "node", sha256: "sha256:" + "1".repeat(64) },
      productionLock: { path: "pnpm-lock.yaml", sha256: "sha256:" + "2".repeat(64) },
      piProxy: { path: "dist/cli/pi-rpc-command.sh", sha256: "sha256:" + revision.repeat(64) } } };
  // A pi_rpc-only pack (Smarty seam) declares only the pi_rpc compatibility key; the shared identity type predates it.
  return { schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: "sha256:" + createHash("sha256").update(canonicalProviderPackJson(payload)).digest("hex") } as unknown as ProviderPackIdentity;
};
type Pack = ProviderPackIdentity;
const savedDigest = (stateDirectory: string) =>
  JSON.parse(readFileSync(join(stateDirectory, "provider-pack-authority.json"), "utf8")).manifest.digest as string;

/** The conversation's first turn admitted pack A and saved it as the conversation's pack authority. */
function firstTurn() {
  const stateDirectory = mkdtempSync(join(tmpdir(), "provider-pack-authority-fork-")); directories.push(stateDirectory);
  const packA = piPack("a"), packB = piPack("b");
  resolveRemoteProviderPackAuthority({ stateDirectory, binding, reattach: false, runnerArtifact, current: () => packA }).verified();
  expect(savedDigest(stateDirectory)).toBe(packA.digest);
  return { input: { stateDirectory, binding, runnerArtifact }, stateDirectory, packA, packB };
}

describe("an operator-selected Pi pack replacing a continuing conversation's saved pack", () => {
  it("the next cold turn of a continuing conversation takes the newly mapped pack and saves it", () => {
    const { input, stateDirectory, packB } = firstTurn();
    const next = resolveRemoteProviderPackAuthority({ ...input, reattach: false, retainProviderPack: true,
      supersedesSaved: saved => supersedesSavedPiProviderPack(saved, packB), current: () => packB });
    expect(next.manifest.digest).toBe(packB.digest);
    expect(next.superseded).toBe(true);
    // The turn selects like a fresh launch: it records what it verified, so a later reattachment pins B.
    expect(() => next.select(packB)).not.toThrow();
    next.verified();
    expect(savedDigest(stateDirectory)).toBe(packB.digest);
    const reattached = resolveRemoteProviderPackAuthority({ ...input, reattach: true, current: () => piPack("c") });
    expect(reattached.manifest.digest).toBe(packB.digest);
  });

  it("without the operator's replacement the continuing turn keeps its saved pack (the served behaviour)", () => {
    const { input, packA, packB } = firstTurn();
    const next = resolveRemoteProviderPackAuthority({ ...input, reattach: false, retainProviderPack: true, current: () => packB });
    expect(next.manifest).toEqual(packA);
    expect(next.superseded).toBe(false);
    expect(() => next.select(packB)).toThrow("cannot replace an attached pack authority");
  });

  it("keeps the saved pack for a reattached or warm-adopted live process and never asks", () => {
    const { input, packA, packB } = firstTurn();
    const supersedesSaved = vi.fn(() => true);
    const attached = resolveRemoteProviderPackAuthority({ ...input, reattach: true, retainProviderPack: true, supersedesSaved, current: () => packB });
    expect(attached.manifest).toEqual(packA);
    expect(attached.superseded).toBe(false);
    expect(supersedesSaved).not.toHaveBeenCalled();
    expect(() => attached.select(packB)).toThrow("cannot replace an attached pack authority");
  });

  it.each([
    ["the same pack", (a: Pack) => a, false],
    ["another Pi version", () => piPack("b", { pi: "0.71.0" }), false],
    ["another Pi contract", () => piPack("b", { contract: "sha256:" + "f".repeat(64) }), false],
    ["another pi_rpc compatibility revision", () => piPack("b", { compat: 2 }), false],
    ["another target", () => piPack("b", { architecture: "arm64" }), false],
    ["a newer build of the same Pi interface", (_a: Pack, b: Pack) => b, true],
  ] as const)("for %s: replaces the saved pack only when the Pi interface is kept", (_name, make, replaces) => {
    const { input, packA, packB } = firstTurn();
    const selected = make(packA, packB);
    expect(supersedesSavedPiProviderPack(packA, selected)).toBe(replaces);
    const next = resolveRemoteProviderPackAuthority({ ...input, reattach: false, retainProviderPack: true,
      supersedesSaved: saved => supersedesSavedPiProviderPack(saved, selected), current: () => selected });
    expect(next.manifest).toEqual(replaces ? selected : packA);
    expect(next.superseded).toBe(replaces);
    if (!replaces) expect(() => next.select(selected)).toThrow("cannot replace");
  });

  it("an OpenCode pack (no pi_rpc compatibility) never replaces a saved pack", () => {
    const saved = piPack("a");
    const openCode = structuredClone(piPack("b")) as unknown as { payload: Record<string, unknown>; digest: string; schema: string };
    openCode.payload.compatibility = { opencode: 1, acpx: 1 };
    delete openCode.payload.pi_rpc;
    openCode.digest = "sha256:" + createHash("sha256").update(canonicalProviderPackJson(openCode.payload)).digest("hex");
    expect(supersedesSavedPiProviderPack(saved, openCode as never)).toBe(false);
  });
});
