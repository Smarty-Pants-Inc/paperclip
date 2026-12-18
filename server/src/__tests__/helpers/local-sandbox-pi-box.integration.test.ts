import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { chmod, copyFile, mkdir, mkdtemp, readFile, stat, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { completionContracts, environmentLeases, environments, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./native-restart.js";
import { createLocalSandboxPiBox, LOCAL_BOX_PI_SESSION_ID, LOCAL_BOX_RUNNERD, localSandboxPiBoxUnavailable } from "./local-sandbox-pi-box.js";
import { createRunnerdBackend } from "../../services/native-runtime/native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "../../services/native-runtime/native-session-resume.js";

// The local box helper's own proof: the executor launches this checkout's runnerd on the box through the sandbox target, reaches it
// through the box's TLS ingress, and the box's Pi proxy (the fake app server) opens the thread. Synthetic ids only.
if (localSandboxPiBoxUnavailable) process.stdout.write(`LOCAL_SANDBOX_PI_BOX skipped: ${localSandboxPiBoxUnavailable}\n`);
const suite = localSandboxPiBoxUnavailable ? describe.skip : describeEmbeddedPostgres;
const plainSuite = localSandboxPiBoxUnavailable ? describe.skip : describe;

// A box shares nothing with another box or with the build it runs: the executor's file transfer onto a box path that a Runner is executing (or that is another box's
// hard link of the shared build) must never write into that file. ETXTBSY ("text file is busy") is what such a write answers when the file is running.
plainSuite("a local sandbox box's file transfer never writes into a running binary", () => {
  const transfer = (box: Awaited<ReturnType<typeof createLocalSandboxPiBox>>, files: Array<{ sourcePath: string; targetPath: string; mode?: number }>) =>
    box.target({ environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: randomUUID() }).runner!.syncIn!([{ operationId: randomUUID(), direction: "in",
      files: files.map(file => ({ kind: "file" as const, ...file })) } as never]);

  it("replaces an executing file by name: the running process keeps its own binary, the path holds the new one", async () => {
    const box = await createLocalSandboxPiBox({});
    const scratch = await mkdtemp(join(tmpdir(), "local-box-busy-"));
    try {
      const running = join(scratch, "tool");
      await copyFile(process.execPath, running);
      await writeFile(join(scratch, "next"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
      // A real process executing `running`, so a write to it is the one Linux refuses with ETXTBSY.
      const child = spawn(running, ["-e", "setTimeout(() => {}, 60000)"], { stdio: "ignore", detached: true });
      try {
        await new Promise<void>(done => setTimeout(done, 300));
        expect(() => process.kill(child.pid!, 0)).not.toThrow();
        await transfer(box, [{ sourcePath: join(scratch, "next"), targetPath: running, mode: 0o755 }]);
        expect(await readFile(running, "utf8")).toBe("#!/bin/sh\nexit 0\n");
        expect(() => process.kill(child.pid!, 0), "the running process was not disturbed").not.toThrow();
      } finally { try { process.kill(child.pid!, "SIGKILL"); } catch { /* gone */ } }
    } finally { await box.close(); }
  }, 60_000);

  it("a box's transfer of the build onto its own path leaves another box's executing copy of that same build (a hard link of it) running", async () => {
    // As two end-to-end files run in parallel: both boxes' runnerd paths are hard links of ONE build, and the first box's Runner is executing it. Opening the second
    // box's path for writing (even to write the same bytes) is opening the file that is running. A stand-in build keeps the real one out of it.
    const scratch = await mkdtemp(join(tmpdir(), "local-box-shared-"));
    const standIn = join(scratch, "paperclip-runnerd");
    await copyFile(process.execPath, standIn);
    await chmod(standIn, 0o755);
    vi.stubEnv("PAPERCLIP_LOCAL_BOX_RUNNERD", standIn);
    vi.resetModules();
    const fresh = await import("./local-sandbox-pi-box.js");
    const first = await fresh.createLocalSandboxPiBox({}), second = await fresh.createLocalSandboxPiBox({});
    try {
      const firstPath = join(first.runtime, "bin", "paperclip-runnerd"), secondPath = join(second.runtime, "bin", "paperclip-runnerd");
      expect((await stat(firstPath)).ino, "the boxes link one build").toBe((await stat(secondPath)).ino);
      const child = spawn(firstPath, ["-e", "setTimeout(() => {}, 60000)"], { stdio: "ignore", detached: true });
      try {
        await new Promise<void>(done => setTimeout(done, 300));
        expect(() => process.kill(child.pid!, 0)).not.toThrow();
        await transfer(second, [{ sourcePath: standIn, targetPath: secondPath, mode: 0o755 }]);
        expect(() => process.kill(child.pid!, 0), "the first box's Runner keeps running").not.toThrow();
        expect((await stat(secondPath)).ino, "the second box now has its own file").not.toBe((await stat(firstPath)).ino);
      } finally { try { process.kill(child.pid!, "SIGKILL"); } catch { /* gone */ } }
    } finally {
      await first.close(); await second.close();
      vi.unstubAllEnvs();
      vi.resetModules();
    }
  }, 120_000);

  it("never writes into the shared build a box links: another box's runnerd stays the same file with the same bytes", async () => {
    const first = await createLocalSandboxPiBox({}), second = await createLocalSandboxPiBox({});
    try {
      const inodeOf = async (path: string) => (await stat(path)).ino;
      const shared = { ino: await inodeOf(LOCAL_BOX_RUNNERD), bytes: createHash("sha256").update(await readFile(LOCAL_BOX_RUNNERD)).digest("hex") };
      const firstPath = join(first.runtime, "bin", "paperclip-runnerd"), secondPath = join(second.runtime, "bin", "paperclip-runnerd");
      // Where the executor stages the Runner on a box: the same bytes it already holds (a re-sync of an unchanged build).
      await transfer(second, [{ sourcePath: LOCAL_BOX_RUNNERD, targetPath: secondPath, mode: 0o755 }]);
      expect(await inodeOf(LOCAL_BOX_RUNNERD), "the shared build is the file it was").toBe(shared.ino);
      expect(createHash("sha256").update(await readFile(LOCAL_BOX_RUNNERD)).digest("hex")).toBe(shared.bytes);
      expect(await inodeOf(secondPath), "the box's own file is not the shared build").not.toBe(shared.ino);
      expect(createHash("sha256").update(await readFile(secondPath)).digest("hex")).toBe(shared.bytes);
      // The other box is untouched.
      expect(createHash("sha256").update(await readFile(firstPath)).digest("hex")).toBe(shared.bytes);
    } finally { await first.close(); await second.close(); }
  }, 60_000);
});

plainSuite("a local sandbox box's Pi proxy that files a result", () => {
  it("writes the final assistant reply into the Pi session file where Pi keeps it, before the result is visible", async () => {
    const resultFile = join(await mkdtemp(join(tmpdir(), "local-box-result-")), "report.json");
    await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done." }));
    const reply = "The output is ready: the long command finished.";
    const box = await createLocalSandboxPiBox({ providerFlags: ["--proxy-run-result-file", resultFile], finalAssistantReply: reply });
    try {
      const normalizedSessionId = "local-box-reply-session";
      const runtimeDir = join(box.root, "pi-runtime-dir");
      await mkdir(runtimeDir, { recursive: true });
      const proxy = spawn("sh", [join(box.providerPackPath, "dist", "cli", "pi-rpc-command.sh")], { stdio: ["pipe", "pipe", "ignore"],
        env: { PATH: process.env.PATH ?? "/usr/bin:/bin", PAPERCLIP_PI_RUNTIME_DIR: runtimeDir, PAPERCLIP_NORMALIZED_SESSION_ID: normalizedSessionId } });
      const lines: string[] = [];
      proxy.stdout.setEncoding("utf8").on("data", (chunk: string) => lines.push(...chunk.split("\n").filter(Boolean)));
      try {
        const send = (message: Record<string, unknown>) => proxy.stdin.write(`${JSON.stringify(message)}\n`);
        send({ id: 1, method: "initialize", params: {} });
        send({ method: "initialized" });
        send({ id: 2, method: "thread/start", params: { cwd: box.remoteCwd } });
        await vi.waitFor(() => expect(lines.some(line => line.includes('"id":2'))).toBe(true), { timeout: 10_000 });
        send({ id: 3, method: "turn/start", params: { input: [{ type: "text", text: "Run it." }] } });
        await vi.waitFor(() => expect(lines.some(line => line.includes("paperclip/runResult"))).toBe(true), { timeout: 10_000 });
      } finally {
        proxy.kill("SIGKILL");
      }
      const session = join(runtimeDir, "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"), "session.jsonl");
      const entries = (await readFile(session, "utf8")).trim().split("\n").map(line => JSON.parse(line) as Record<string, unknown>);
      expect(entries[0]).toMatchObject({ type: "session", version: 3, id: LOCAL_BOX_PI_SESSION_ID });
      // Pi's own links: the proxy-start entry has an id, the turn's prompt hangs off it, and the reply off the prompt.
      expect(entries.at(-3)).toMatchObject({ type: "custom", id: expect.stringMatching(/^start\d+$/), parentId: null });
      expect(entries.at(-2)).toMatchObject({ type: "message", parentId: entries.at(-3)!.id, message: { role: "user", content: "Run it." } });
      expect(entries.at(-1)).toMatchObject({ type: "message", parentId: entries.at(-2)!.id,
        message: { role: "assistant", content: [{ type: "text", text: reply }], stopReason: "stop" } });
      const calls = await box.callLog();
      expect(calls.indexOf("pi-session-final-reply:written")).toBeGreaterThan(-1);
      expect(calls.indexOf("pi-session-final-reply:written")).toBeLessThan(calls.indexOf("proxy-run-result:sent"));
    } finally {
      await box.close();
    }
  }, 60_000);
});
suite("a local sandbox box running a real Runner and a Pi proxy", () => {
  const environment = nativeRestartFixture();

  it("launches the Runner on the box, reaches it through the ingress, and opens the Pi thread", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId, native } = await environment.seedRun(randomUUID());
    const box = await createLocalSandboxPiBox({ remoteCwd: join(runtimeRoot, runId) });
    process.stdout.write(`RUNNERD_UNDER_TEST sha256=${box.runnerdSha256} path=${box.runnerBinary}\n`);
    try {
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const execution: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "pi_rpc", model: "example/model" },
        workspace: { cwd: box.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
        task: { identifier: issueId, title: "Local box", prompt: "First", description: null, workMode: "standard" },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { nativeExecutionInput: execution,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, runId));
      const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
      await db.insert(environments).values({ id: environmentId, name: `Local box ${environmentId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
        provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd: box.remoteCwd } });
      const logs: string[] = [];
      const backend = await createRunnerdBackend({ db, execution, runnerInstanceId: native.runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId, providerLeaseId, outcome: "created" }),
        onLog: async (_stream: string, line: string) => { logs.push(line); } } as never);
      await box.phase("open");
      const session = await backend.openSession({ identity: { companyId, issueId, agentId, runId, sessionId: native.normalizedSessionId }, workingDirectory: box.remoteCwd })
        .catch((error: Error) => { throw new Error(`${error.message}\n${logs.join("").slice(-4_000)}\nsent=${box.sent.map(entry => entry.label).join(",")}`); });
      expect(box.sent.map(entry => entry.label)).toContain("paperclip-runner-launch");
      expect((await box.calls("thread/start")).open).toBe(1);
      expect(await box.callsByProcess("thread/start")).toEqual([1]);
      expect(box.liveProcesses().length, "the Runner and the Pi proxy run on the box").toBeGreaterThan(0);
      // The cut: every process of the box at once, no file removed, and nothing runs there until the box is restored.
      const runnerState = join(box.runtime, "sessions", createHash("sha256").update(native.normalizedSessionId).digest("hex"), "runner");
      await box.cut();
      expect(box.liveProcesses()).toEqual([]);
      expect(existsSync(join(runnerState, "runner-process.identity"))).toBe(true);
      expect(existsSync(join(runnerState, "runner-state.json"))).toBe(true);
      const piSession = join(runnerState, "pi-sessions", createHash("sha256").update(native.normalizedSessionId).digest("hex"), "session.jsonl");
      // The Pi session file is the provider's own thread: its header names the thread the session opened.
      expect(JSON.parse((await readFile(piSession, "utf8")).split("\n")[0]!)).toMatchObject({ type: "session", version: 3,
        id: (await session.snapshot()).sessionId });
      const target = box.target({ environmentId, leaseId, providerLeaseId });
      expect((await target.runner!.execute({ command: "true" })).exitCode).toBe(255);
      box.restore();
      expect((await target.runner!.execute({ command: "true" })).exitCode).toBe(0);
      // The session's Runner died with the cut: its close can only end in failure once the box is closed below, so it is
      // started, never awaited.
      void session.close({ reason: "local box proof" }).catch(() => undefined);
    } finally {
      await box.close();
    }
  }, 120_000);
});
