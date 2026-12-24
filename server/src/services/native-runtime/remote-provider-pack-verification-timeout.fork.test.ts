import { createHash } from "node:crypto";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { describe, expect, it, vi } from "vitest";
import { canonicalProviderPackJson, verifyRemoteProviderPack, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
const manifest = (revision: string): ProviderPackIdentity => {
  const payload = {
    compatibility: { opencode: 1, acpx: 1 },
    contractDigest: sha("contracts"),
    pins: { opencode: "1.18.34", nodeMinimum: "24.11.0" },
    target: { platform: "linux", architecture: "x64" },
    runnerSourceRevision: revision.repeat(40),
    artifacts: Object.fromEntries(Object.entries({
      nodeCommand: "node_modules/node/bin/node", opencodeCommand: "node_modules/.bin/opencode",
      productionLock: "pnpm-lock.yaml", opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
      grokLauncher: "dist/providers/grok/launcher.cjs",
    }).map(([name, path]) => [name, { path, sha256: sha(`${revision}-${name}`) }])) as ProviderPackIdentity["payload"]["artifacts"],
  };
  return { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: sha(canonicalProviderPackJson(payload)) };
};

describe("installed provider pack compatibility", () => {
  it("scales the verify deadline from the recorded pack size so a 31 s answer passes", async () => {
    const large = manifest("b");
    (large.payload as ProviderPackIdentity["payload"] & { packBytes?: number }).packBytes = 3_200_000_000;
    const slow = vi.fn(async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
      if (request.args?.[0] === "--version") return { exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stderr: "", stdout: `${large.payload.pins.opencode}\n` };
      const answered = (request.timeoutMs ?? 0) > 30_000;
      return { exitCode: answered ? 0 : null, signal: null, pid: null, startedAt: null, timedOut: !answered, stderr: "", stdout: answered ? "verified" : "" };
    });
    await expect(verifyRemoteProviderPack({ runner: { execute: slow }, cwd: "/workspace",
      packRoot: "/workspace/provider-pack", manifest: large })).resolves.toEqual(large);
    expect(slow.mock.calls[0][0].timeoutMs).toBeGreaterThan(30_000);
    expect(slow.mock.calls[0][0].timeoutMs).toBeLessThanOrEqual(120_000);
    const small = manifest("b");
    const quick = vi.fn(async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => ({
      exitCode: 0, signal: null, pid: null, startedAt: null, timedOut: false, stderr: "",
      stdout: request.args?.[0] === "--version" ? `${small.payload.pins.opencode}\n` : "verified" }));
    await expect(verifyRemoteProviderPack({ runner: { execute: quick }, cwd: "/workspace",
      packRoot: "/workspace/provider-pack", manifest: small })).resolves.toEqual(small);
    expect(quick.mock.calls[0][0].timeoutMs).toBe(30_000);
  });
  it("names a verification timeout apart from a manifest mismatch", async () => {
    const expected = manifest("b");
    const timedOut = vi.fn(async () => ({ exitCode: null, signal: null, pid: null, startedAt: null, timedOut: true, stderr: "", stdout: "" }));
    await expect(verifyRemoteProviderPack({ runner: { execute: timedOut }, cwd: "/workspace",
      packRoot: "/workspace/provider-pack", manifest: expected }))
      .rejects.toMatchObject({ failureCheck: "verify_timeout" });
    expect(timedOut).toHaveBeenCalledTimes(2);
  });
});
