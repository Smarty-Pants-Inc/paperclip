import { describe, expect, it, vi } from "vitest";
import { closeSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { access, lstat, readdir, rm, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { type NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { existsSync } from "node:fs";
import { createHash } from "node:crypto";
import { resolveNativeBilling, resolveNativeHarnessPersistenceProfile, isTransientRemoteCheckpointReadFailure, readRemoteRunnerProviderState } from "./native-session-executor.js";

vi.mock("node:fs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:fs")>();
  return { ...actual, closeSync: vi.fn(actual.closeSync), openSync: vi.fn(actual.openSync), readFileSync: vi.fn(actual.readFileSync), renameSync: vi.fn(actual.renameSync), writeFileSync: vi.fn(actual.writeFileSync) };
});

const execution = {
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: {
    companyId: "company",
    runId: "run-native-cancel",
    issueId: "issue",
    agentId: "agent",
    executionWorkspaceId: "workspace",
  },
  task: {
    identifier: "PAP-NATIVE",
    title: "Exercise the native session",
    description: null,
    prompt: "Complete the native session test task.",
    workMode: "standard",
  },
  workspace: {
    cwd: "/tmp/paperclip-native-session-test",
    repoUrl: null,
    repoRef: null,
    branchName: null,
  },
  session: {
    normalizedSessionId: "session-native-cancel",
    driverKind: "codex_app_server",
    protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  },
  completionContract: {
    id: "contract",
    sha256: "sha",
    schemaVersion: "paperclip.completion-contract.v1",
    contract: {
      revision: "1",
      objective: "Exercise the native session.",
      criteria: [{ id: "objective", requirement: "The session completes." }],
    },
  },
  interactionResponses: [],
  credentialBindings: [],
} as NativeExecutionInputV1;

describe("native provider usage normalization", () => {
  it("preserves authoritative Pi connection identity", () => {
    const identity = { provider: "anthropic", biller: "anthropic", billingType: "metered_api" as const };
    expect(resolveNativeBilling({ kind: "pi_rpc", model: "paperclip/claude-test" }, {}, identity)).toEqual(identity);
  });

  it("keeps Pi namespaced models and unknown gateways outside direct OpenAI rate-card pricing", async () => {
    const { priceCodexReceipt } = await import("../codex-pricing.js");
    const receipt = { ...resolveNativeBilling({ kind: "pi_rpc", model: "openai/gpt-6.1-sol" }, { OPENAI_API_KEY: "fixture" }),
      model: "openai/gpt-6.1-sol", complete: true, usageBasis: "per_run" as const, usage: { inputTokens: 1000, cachedInputTokens: 100, outputTokens: 100 } };
    expect(priceCodexReceipt(receipt).costUsdExact).toBeUndefined();
    expect(priceCodexReceipt({ ...receipt, model: "gpt-6.1-sol" }).costUsdExact).toBe("0.003010000");
    expect(priceCodexReceipt({ ...receipt, model: "gpt-6.1-sol", biller: "unknown" }).costUsdExact).toBeUndefined();
  });
});

describe("native harness persistence profiles", () => {
  it("leaves a Pi session's re-creatable tool stores and its launch-time model route out of its save, never its conversation", () => {
    const execution = { provider: { kind: "pi_rpc" }, session: {
      driverKind: "pi_rpc", normalizedSessionId: "session", protocolVersion: 1,
      lifecyclePolicy: { mode: "warm", idleTimeoutMs: 28_800_000 },
    } } as unknown as NativeExecutionInputV1;
    const [runner] = resolveNativeHarnessPersistenceProfile(execution).directories;
    const home = `pi-sessions/${createHash("sha256").update("session").digest("hex")}/pi-home`;
    expect(runner).toEqual({ name: "runner", location: "runner", excludeEntries: [
      `${home}/data/pnpm`, `${home}/.rustup`, `${home}/.cargo`, `${home}/cache`, `${home}/node-compile-cache`, `${home}/.npm/_cacache`, `${home}/hindsight-pages`, `${home}/agent/models.json`,
      `${home}/.local/share/pnpm/store`, `${home}/go/pkg`, `${home}/.cache/node-gyp`, `${home}/.cache/pnpm`, `${home}/.bun/install/cache`,
      `${home}/.cache/ms-playwright`, `${home}/.pnpm-store`, `${home}/.cache/npm`, `${home}/.cache/yarn`, `${home}/.cache/pip`, `${home}/.cache/uv`] });
    for (const kept of [`${home}/agent/sessions/2026-11-27.jsonl`, `${home}/agent/settings.json`, "pi-sessions/x/session.jsonl", `${home}/data/pi`, `${home}/.npm/_logs/2026-11-27-debug-0.log`,
      `${home}/scratch/go/pkg/notes.md`, `${home}/go/src/main.go`, `${home}/.local/share/notes`, `${home}/.config/tool.json`, `${home}/.bun/bin/tool`])
      expect(runner!.excludeEntries.some(excluded => kept === excluded || kept.startsWith(`${excluded}/`))).toBe(false);
  });
});

it.each(["whole", "absent", "oversize"] as const)("readRemoteRunnerProviderState reads whole or refuses: %s", async scenario => {
  const payload = { data: "x".repeat((scenario === "oversize" ? 16 : 8) * 1024 * 1024), tail: "complete" };
  const bytes = JSON.stringify(payload), execute = vi.fn(async () => { throw new Error("stdout fallback forbidden"); }); let target = "";
  const syncOut = vi.fn(async (operations: Array<{ files: Array<{ sourcePath: string; targetPath: string; kind: string; mode?: number }> }>) => {
    const file = operations[0]!.files[0]!; expect(operations).toHaveLength(1); expect(operations[0]!.files).toHaveLength(1);
    expect(file).toMatchObject({ sourcePath: "/state/codex-provider-state.json", kind: "file", mode: 0o600 });
    target = file.targetPath; expect((await lstat(dirname(target))).mode & 0o777).toBe(0o700);
    await writeFile(target, bytes, { mode: file.mode });
    return { operations: [{ operationId: "test", filesTransferred: 1, bytesTransferred: 1 }] };
  });
  const result = readRemoteRunnerProviderState({ runner: { execute, ...(scenario === "absent" ? {} : { syncOut }) } as never, stateDirectory: "/state", execution });
  if (scenario === "whole") {
    expect(Buffer.byteLength(Buffer.from(bytes).toString("base64"))).toBeGreaterThan(8 * 1024 * 1024); await expect(result).resolves.toEqual(payload);
  } else await expect(result).rejects.toThrow(`runner_remote_provider_state_unavailable: ${scenario === "absent" ? "native_sync_out_required" : "file_exceeds_16_mib"}`);
  expect(execute).not.toHaveBeenCalled();
  if (target) await expect(access(dirname(target))).rejects.toMatchObject({ code: "ENOENT" });
});

it.each([0, 1, 3])("readRemoteRunnerProviderState fences late publication (mkdir races: %s)", async races => {
  const actual = await vi.importActual<typeof import("node:fs")>("node:fs");
  const { logger } = await import("../../middleware/logger.js");
  const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
  vi.useFakeTimers(); let target = "", finish!: () => void, remaining = races;
  vi.mocked(renameSync).mockImplementation((source, destination) => { actual.renameSync(source, destination);
    if (source === dirname(target) && remaining > 0) { remaining--; mkdirSync(source, { recursive: true });
      const staged = `${source}.racing`; writeFileSync(staged, "raced provider state"); actual.renameSync(staged, target); }
  });
  const pending = new Promise<void>(resolve => { finish = resolve; });
  try {
    const syncOut = vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
      target = operations[0]!.files[0]!.targetPath; await pending;
    });
    const result = readRemoteRunnerProviderState({ runner: { syncOut } as never, stateDirectory: "/state", execution });
    const rejected = expect(result).rejects.toThrow("runner_remote_provider_state_unavailable: sync_out_timeout");
    await vi.advanceTimersByTimeAsync(59_999); expect(vi.getTimerCount()).toBe(1); vi.mocked(openSync).mockClear();
    await vi.advanceTimersByTimeAsync(1); await rejected;
    const error = await result.catch(error => error);
    expect(isTransientRemoteCheckpointReadFailure(error)).toBe(false);
    expect(vi.mocked(openSync).mock.calls.every(([path, flags, mode]) => path === dirname(target) && flags === "wx" && mode === 0o400)).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    if (races === 3) expect(existsSync(target)).toBe(true);
    finish(); await syncOut.mock.results[0]!.value; await Promise.resolve();
    const staged = `${dirname(target)}.staged`; writeFileSync(staged, "late provider state");
    try {
      expect((await readdir(dirname(dirname(target)))).filter(name => name.startsWith(`${basename(dirname(target))}.dead-`))).toEqual([]);
      if (races === 3) {
        expect(remaining).toBe(0); expect(existsSync(dirname(target))).toBe(false);
        expect(warn).toHaveBeenCalledExactlyOnceWith({ code: "EEXIST", root: basename(dirname(target)) }, "provider-state timeout fence failed");
      } else expect(warn).not.toHaveBeenCalled();
      if (races !== 3) {
        expect(() => { mkdirSync(dirname(target), { recursive: true }); renameSync(staged, target); }).toThrow();
        expect(() => renameSync(staged, target)).toThrow(expect.objectContaining({ code: "ENOTDIR" })); expect(existsSync(target)).toBe(false);
        expect((await lstat(dirname(target))).mode & 0o777).toBe(0o400); expect(readFileSync(dirname(target))).toHaveLength(0);
      }
      const syncOutAgain = vi.fn(async (ops: Array<{ files: Array<{ targetPath: string }> }>) => {
        expect(dirname(ops[0]!.files[0]!.targetPath)).not.toBe(dirname(target)); writeFileSync(ops[0]!.files[0]!.targetPath, "{}");
      });
      await expect(readRemoteRunnerProviderState({ runner: { syncOut: syncOutAgain } as never, stateDirectory: "/state", execution })).resolves.toEqual({});
    } finally { await rm(staged, { force: true }); }
  } finally {
    finish(); await pending; vi.mocked(renameSync).mockImplementation(actual.renameSync); warn.mockRestore(); vi.useRealTimers();
    if (target) {
      await rm(dirname(target), { recursive: true, force: true });
      await rm(`${dirname(target)}.staged`, { force: true });
      for (const name of await readdir(dirname(dirname(target)))) {
        if (name.startsWith(`${basename(dirname(target))}.dead-`)) await rm(join(dirname(dirname(target)), name), { recursive: true, force: true });
      }
    }
  }
});

it("readRemoteRunnerProviderState logs EIO and cleans an unfenced root when syncOut settles", async () => {
  const actual = await vi.importActual<typeof import("node:fs")>("node:fs");
  const { logger } = await import("../../middleware/logger.js");
  const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
  vi.useFakeTimers(); let target = "", finish!: () => void;
  const pending = new Promise<void>(resolve => { finish = resolve; });
  vi.mocked(renameSync).mockImplementationOnce(() => { throw Object.assign(new Error("private path must not be logged"), { code: "EIO" }); });
  const syncOut = vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
    target = operations[0]!.files[0]!.targetPath; await pending; writeFileSync(target, "{}");
  });
  try {
    const result = readRemoteRunnerProviderState({ runner: { syncOut } as never, stateDirectory: "/state", execution });
    const rejected = expect(result).rejects.toThrow("runner_remote_provider_state_unavailable: sync_out_timeout");
    await vi.advanceTimersByTimeAsync(60_000); await rejected;
    expect(warn).toHaveBeenCalledExactlyOnceWith({ code: "EIO", root: basename(dirname(target)) }, "provider-state timeout fence failed");
    expect((await lstat(dirname(target))).isDirectory()).toBe(true);
    finish(); await syncOut.mock.results[0]!.value; await Promise.resolve();
    await expect(access(dirname(target))).rejects.toMatchObject({ code: "ENOENT" });
  } finally {
    finish(); await syncOut.mock.results[0]?.value; vi.mocked(renameSync).mockImplementation(actual.renameSync); warn.mockRestore(); vi.useRealTimers();
    if (target) await rm(dirname(target), { recursive: true, force: true });
  }
});

it("readRemoteRunnerProviderState keeps its fence after close EIO and syncOut settlement", async () => {
  const actual = await vi.importActual<typeof import("node:fs")>("node:fs");
  const { logger } = await import("../../middleware/logger.js");
  const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
  vi.useFakeTimers(); let target = "", finish!: () => void;
  const pending = new Promise<void>(resolve => { finish = resolve; });
  const onSettled = vi.spyOn(pending, "finally");
  const syncOut = vi.fn((operations: Array<{ files: Array<{ targetPath: string }> }>) => {
    target = operations[0]!.files[0]!.targetPath; return pending;
  });
  vi.mocked(closeSync).mockClear();
  vi.mocked(closeSync).mockImplementationOnce(fd => {
    actual.closeSync(fd);
    throw Object.assign(new Error("private close path must not be logged"), { code: "EIO" });
  });
  // Instrument the old writeFileSync path too: exclusive create succeeds, then close throws.
  vi.mocked(writeFileSync).mockImplementation((path, data, options) => {
    if (path === dirname(target)) closeSync(actual.openSync(path, "wx", 0o400));
    else actual.writeFileSync(path, data, options);
  });
  try {
    const result = readRemoteRunnerProviderState({ runner: { syncOut } as never, stateDirectory: "/state", execution });
    const rejected = expect(result).rejects.toThrow("runner_remote_provider_state_unavailable: sync_out_timeout");
    await vi.advanceTimersByTimeAsync(60_000); await rejected;
    expect(closeSync).toHaveBeenCalledTimes(1);
    expect((await lstat(dirname(target))).isFile()).toBe(true);
    finish(); await pending; await Promise.resolve();
    expect(existsSync(dirname(target))).toBe(true);
    expect(onSettled).toHaveBeenCalledTimes(1); // Dead-root cleanup only; never original-root fallback.
    expect((await lstat(dirname(target))).mode & 0o777).toBe(0o400);
    expect(readFileSync(dirname(target))).toHaveLength(0);
    expect(warn).toHaveBeenCalledExactlyOnceWith({ code: "EIO", root: basename(dirname(target)) }, "provider-state timeout fence close failed");
    const staged = `${dirname(target)}.staged`; writeFileSync(staged, "late provider state");
    expect(() => { mkdirSync(dirname(target), { recursive: true }); renameSync(staged, target); }).toThrow();
    expect(() => renameSync(staged, target)).toThrow(expect.objectContaining({ code: "ENOTDIR" }));
    expect(existsSync(target)).toBe(false);
  } finally {
    finish(); await pending; await Promise.resolve();
    vi.mocked(closeSync).mockImplementation(actual.closeSync); vi.mocked(writeFileSync).mockImplementation(actual.writeFileSync);
    onSettled.mockRestore(); warn.mockRestore(); vi.useRealTimers();
    if (target) {
      await rm(dirname(target), { recursive: true, force: true });
      await rm(`${dirname(target)}.staged`, { force: true });
    }
  }
});

it("readRemoteRunnerProviderState removes a recreated dead root again when syncOut settles", async () => {
  vi.useFakeTimers(); let target = "", deadRoot = "", finish!: () => void;
  const pending = new Promise<void>(resolve => { finish = resolve; });
  const syncOut = vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
    target = operations[0]!.files[0]!.targetPath; await pending;
  });
  try {
    const result = readRemoteRunnerProviderState({ runner: { syncOut } as never, stateDirectory: "/state", execution });
    const rejected = expect(result).rejects.toThrow("runner_remote_provider_state_unavailable: sync_out_timeout");
    await vi.advanceTimersByTimeAsync(60_000); await rejected;
    deadRoot = String(vi.mocked(renameSync).mock.calls.find(([source]) => source === dirname(target))![1]);
    expect(existsSync(deadRoot)).toBe(false);
    mkdirSync(deadRoot); writeFileSync(join(deadRoot, "provider-state.json"), "late publish");
    finish(); await syncOut.mock.results[0]!.value; await Promise.resolve();
    expect(existsSync(deadRoot)).toBe(false);
    expect((await lstat(dirname(target))).isFile()).toBe(true);
  } finally {
    finish(); await syncOut.mock.results[0]?.value; vi.useRealTimers();
    if (target) await rm(dirname(target), { recursive: true, force: true });
    if (deadRoot) await rm(deadRoot, { recursive: true, force: true });
  }
});
