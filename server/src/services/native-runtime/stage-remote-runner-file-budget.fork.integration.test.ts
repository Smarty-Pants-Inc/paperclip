import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, stat, truncate, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { environmentLeases, environments, plugins } from "@paperclipai/db";
import type { EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { readRemoteRunnerProviderState, resolveNativeHarnessPersistenceProfile, stageRemoteRunnerFile, syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const MiB = 1024 ** 2;
const provider = "directory-transfer";

describeEmbeddedPostgres("Runner file transfers through the sandbox worker", () => {
  const fixture = nativeRestartFixture();
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  let sequence = 0;

  beforeAll(async () => {
    const { db } = await fixture.seedRun("PLUGIN");
    const worker = "runner-file-transfer.fork.mjs";
    const manifest: PaperclipPluginManifestV1 = {
      id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Directory transfer",
      description: "File transfers in a temporary directory", author: "Paperclip", categories: ["automation"],
      capabilities: ["environment.drivers.register"], entrypoints: { worker },
      environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Directory",
        configSchema: { type: "object", properties: { timeoutMs: { type: "number" }, bridgeRequestTimeoutMs: { type: "number" } } } }],
    };
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "../../__tests__/fixtures", worker), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {},
    });
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: provider,
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
  });
  afterAll(async () => {
    await manager.stopAll();
  });

  async function sandbox(config: Record<string, unknown>, sync = true) {
    const run = await fixture.seedRun(`TRANSFER-${++sequence}`);
    const { db } = run;
    const { runtimeRoot, companyId } = fixture.current;
    const remoteCwd = join(runtimeRoot, randomUUID());
    await mkdir(remoteCwd);
    const [environment] = await db.insert(environments).values({ name: randomUUID(), driver: "sandbox",
      status: "active", config: { provider, ...config } }).returning();
    const [lease] = await db.insert(environmentLeases).values({ environmentId: environment!.id,
      companyId, heartbeatRunId: run.runId, providerLeaseId: randomUUID(),
      metadata: { ...config, sandboxProviderPlugin: true, provider, remoteCwd, pluginId: sync ? pluginId : randomUUID() } }).returning();
    const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "codex_local",
      environment: environment!, leaseId: lease!.id, leaseMetadata: lease!.metadata, lease: lease as EnvironmentLease,
      environmentRuntime: environmentRuntimeService(db, { pluginWorkerManager: manager }) });
    if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner)
      throw new Error("Expected a sandbox execution target");
    const receipt = async () => {
      const log = await readFile(join(remoteCwd, "transfers.jsonl"), "utf8");
      const lines = log.trimEnd().split("\n");
      expect(lines, "expected one worker transfer").toHaveLength(1);
      return JSON.parse(lines[0]!);
    };
    return { remoteCwd, target, runner: target.runner, receipt, run };
  }

  it.each([
    ["31 MiB without a configured timeout", 31, {}, 91_000, 121_000],
    ["raises a smaller configured timeout", 31, { timeoutMs: 60_000 }, 91_000, 121_000],
    ["keeps a larger timeout", 31, { timeoutMs: 600_000 }, 91_000, 630_000],
    ["keeps a larger bridge request timeout", 31, { bridgeRequestTimeoutMs: 600_000 }, 91_000, 630_000],
    ["unknown size gets the floor", null, {}, 60_000, 90_000],
    ["300 MiB", 300, {}, 360_000, 390_000],
  ] as const)("stages a Runner file: %s", async (_label, size, config, minimum, rpc) => {
    const { target, runner, remoteCwd, receipt } = await sandbox(config);
    const sourcePath = join(remoteCwd, "pack.tar"), targetPath = join(remoteCwd, "uploaded");
    if (size !== null) {
      await writeFile(sourcePath, "");
      await truncate(sourcePath, size * MiB);
    }
    const clock = vi.spyOn(globalThis, "setTimeout");
    try {
      const stage = stageRemoteRunnerFile({ target, runner, sourcePath, targetPath, mode: 0o700 });
      if (size === null) await expect(stage).rejects.toThrow();
      else {
        await stage;
        expect((await stat(targetPath)).size).toBe(size * MiB);
      }
      const transfer = await receipt();
      expect(transfer.direction).toBe("in");
      expect(transfer.minimumTimeoutMs).toBe(minimum);
      expect(transfer.operations).toEqual([expect.objectContaining({ files: [
        expect.objectContaining({ sourcePath, targetPath, kind: "file", mode: 0o700 }),
      ] })]);
      expect(clock.mock.calls.map(([, ms]) => ms)).toContain(rpc);
    } finally { clock.mockRestore(); }
  });

  function executionFor(run: Awaited<ReturnType<typeof fixture.seedRun>>, remoteCwd: string, provider: "codex" | "pi_rpc") {
    const { companyId, agentId } = fixture.current;
    return buildNativeExecutionInput({
      companyId, agentId, runId: run.runId, normalizedSessionId: run.native.normalizedSessionId,
      issue: { id: run.issueId, title: "Resume", identifier: null, description: null, workMode: "standard" },
      taskPrompt: "Read the saved provider session", provider, runtimeContext: nativeRuntimeContextFixture(),
      workspace: { id: run.runId, cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Resume", criteria: [{ id: "objective", requirement: "Resume" }] } },
    });
  }

  it("keeps the Pi conversation and personal files but not tool stores or the launch route in a save", async () => {
    const { runner, remoteCwd, run, receipt } = await sandbox({});
    const execution = executionFor(run, remoteCwd, "pi_rpc");
    const home = `pi-sessions/${createHash("sha256").update(run.native.normalizedSessionId).digest("hex")}/pi-home`;
    const omitted = ["data/pnpm", ".rustup", ".cargo", "cache", "node-compile-cache", ".npm/_cacache",
      "hindsight-pages", "agent/models.json", ".local/share/pnpm/store", "go/pkg", ".cache/node-gyp",
      ".cache/pnpm", ".bun/install/cache"].map(path => `${home}/${path}`);
    const kept = ["agent/sessions/turn.jsonl", "agent/settings.json", "data/pi", ".npm/_logs/debug.log",
      "scratch/go/pkg/notes.md", "go/src/main.go", ".local/share/notes", ".config/tool.json", ".bun/bin/tool"]
      .map(path => `${home}/${path}`).concat("pi-sessions/other/session.jsonl");
    const sourcePath = join(remoteCwd, "runner"), targetPath = join(remoteCwd, "saved");
    for (const name of [...omitted, ...kept]) {
      await mkdir(dirname(join(sourcePath, name)), { recursive: true });
      await writeFile(join(sourcePath, name), name);
    }
    const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
    await syncRemoteRunnerDirectoryOut({ runner, sourcePath, targetPath, mode: 0o700,
      excludeEntries: directory!.excludeEntries });
    expect((await receipt()).direction).toBe("out");
    for (const name of kept) expect(await readFile(join(targetPath, name), "utf8")).toBe(name);
    for (const name of omitted) await expect(stat(join(targetPath, name))).rejects.toMatchObject({ code: "ENOENT" });
    expect(directory).toEqual({ name: "runner", location: "runner", excludeEntries: omitted });
  });

  it.each(["whole", "absent", "oversize"])("reads a complete remote provider state or refuses: %s", async scenario => {
    const { runner, remoteCwd, receipt, run } = await sandbox({}, scenario !== "absent");
    const execution = executionFor(run, remoteCwd, "codex");
    const sourcePath = join(remoteCwd, "codex-provider-state.json");
    const payload = { data: "x".repeat((scenario === "oversize" ? 16 : 8) * MiB), tail: "complete" };
    await writeFile(sourcePath, JSON.stringify(payload));
    const result = readRemoteRunnerProviderState({ runner, execution, stateDirectory: remoteCwd });
    if (scenario === "whole") await expect(result).resolves.toEqual(payload);
    else await expect(result).rejects.toThrow("runner_remote_provider_state_unavailable: " +
      (scenario === "absent" ? "native_sync_out_required" : "file_exceeds_16_mib"));
    if (scenario === "absent") {
      await expect(receipt()).rejects.toMatchObject({ code: "ENOENT" });
      return;
    }
    const { operations, directoryMode, direction } = await receipt();
    expect(direction).toBe("out");
    expect(directoryMode).toBe(0o700);
    expect(operations).toEqual([expect.objectContaining({ files: [
      expect.objectContaining({ sourcePath, kind: "file", mode: 0o600 }),
    ] })]);
    await expect(stat(dirname(operations[0].files[0].targetPath))).rejects.toMatchObject({ code: "ENOENT" });
  });
});
