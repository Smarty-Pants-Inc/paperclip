import { cp, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { isRunnerResumeStateUnavailable, NativeRunnerResumeStateUnavailableError } from "../contracts/harness-driver.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

it.each(["restore", "refuse", "foreign-state"] as const)(
  "continues a completed warm handoff through external cold-state preparation: %s",
  async (mode) => {
    const root = await mkdtemp(join(tmpdir(), "runnerd-warm-cold-restore-"));
    const saved = await mkdtemp(join(tmpdir(), "runnerd-warm-saved-"));
    const callsPath = join(root, "calls.log");
    const identity = {
      runnerInstanceId: "cold-restore-runner",
      environmentLeaseId: "cold-restore-lease",
      runId: "first-run",
      normalizedSessionId: "cold-restore-session",
      turnId: "first-turn",
      itemId: "first-item",
    };
    const options = {
      runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: fakeCodex,
      codexArgs: fakeCodexArgs(root, "--call-log", callsPath, "--record-process-start"),
      stateDirectory: root,
      lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
      runnerReconnectGraceMs: 2_000,
    };
    const first = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: identity });
    let resumed: ReturnType<typeof createCapabilityRunnerdCodexTransport> | undefined;
    try {
      const opened = await first.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
      const openedThread = opened.thread as { id: string; sessionId: string };
      const thread = { id: openedThread.id, sessionId: openedThread.sessionId };
      await first.transport.attachRun!({ runId: "second-run", turnId: "second-turn", itemId: "second-item" });
      expect((await first.transport.request("thread/read", {})).thread).toMatchObject(thread);
      await first.transport.close();
      const controlPath = join(root, "control-plane", "control-plane-state.json");
      const controlBytes = await readFile(controlPath);
      const control = JSON.parse(controlBytes.toString());
      expect(control.completedWarmTransition.receipt.newIdentity.runId).toBe("second-run");
      const savedRunner = join(saved, "runner");
      await rename(join(root, "runner"), savedRunner);
      const savedState = JSON.parse(await readFile(join(savedRunner, "runner-state.json"), "utf8"));
      expect(savedState).toMatchObject({ lifecycle: "suspended", runId: "second-run" });
      const callsBefore = await readFile(callsPath, "utf8");
      const sentinel = "workspace content must survive cold provider recovery";
      await writeFile(join(root, "workspace-sentinel.txt"), sentinel);
      let prepared = false;
      const prepare = vi.fn(async () => {
        if (prepared) return;
        if (mode === "refuse") throw new Error("fixture cold restore authority refused");
        await cp(savedRunner, join(root, "runner"), { recursive: true, errorOnExist: true });
        if (mode === "foreign-state") {
          await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({
            ...savedState, normalizedSessionId: "another-session",
          }));
        }
        prepared = true;
      });
      const read = vi.fn(async () => JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")));
      const archive = vi.fn(async (request: { archiveKey: string }) => {
        const state = await read();
        const directory = join(root, "authority-epochs", request.archiveKey);
        await mkdir(directory, { recursive: true });
        await rename(join(root, "runner", "runner-state.json"), join(directory, "runner-state.json"));
        return state;
      });
      resumed = createCapabilityRunnerdCodexTransport({
        ...options,
        prpIdentity: { ...identity, runId: "third-run", turnId: "third-turn", itemId: "third-item" },
        resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
        readRunnerState: read,
        prepareExternalRunnerState: prepare,
        archiveExternalRunnerState: archive,
      });
      if (mode === "refuse") {
        await expect(resumed.transport.request("thread/read", {})).rejects.toThrow("fixture cold restore authority refused");
        expect(read).not.toHaveBeenCalled();
        expect(archive).not.toHaveBeenCalled();
        expect(await readFile(callsPath, "utf8")).toBe(callsBefore);
        expect(await readFile(controlPath)).toEqual(controlBytes);
      } else if (mode === "foreign-state") {
        await expect(resumed.transport.request("thread/read", {})).rejects.toThrow("native_runner_authority_rotation_requires_settled_state");
        expect(read).toHaveBeenCalled();
        expect(archive).not.toHaveBeenCalled();
        expect(await readFile(callsPath, "utf8")).toBe(callsBefore);
        expect(await readFile(controlPath)).toEqual(controlBytes);
      } else {
        expect((await resumed.transport.request("thread/read", {})).thread).toMatchObject(thread);
        expect(prepare.mock.invocationCallOrder[0]).toBeLessThan(read.mock.invocationCallOrder[0]);
        const calls = (await readFile(callsPath, "utf8")).trim().split(/\r?\n/);
        expect(calls.filter(call => call === "thread/start")).toHaveLength(1);
        expect(calls.filter(call => call === "thread/resume")).toHaveLength(1);
        expect(calls.filter(call => call === "turn/start")).toHaveLength(0);
        expect(JSON.parse(await readFile(controlPath, "utf8")).identity.runId).toBe("third-run");
        expect(await readFile(join(root, "workspace-sentinel.txt"), "utf8")).toBe(sentinel);
      }
    } finally {
      await Promise.allSettled([first.transport.close(), resumed?.transport.close()]);
      await rm(root, { recursive: true, force: true });
      await rm(saved, { recursive: true, force: true });
    }
  },
  30_000,
);

// Staging class P: a follow-up's new sandbox holds no Runner control-plane
// state and no archived authority epoch for the saved session. The refusal is
// typed so the driver can tell the runtime the saved state cannot resume here.
it.each(["local", "external"] as const)("names a resume that finds no saved %s Runner state", async (placement) => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-resume-state-absent-"));
  const prepare = vi.fn(async () => {});
  try {
    const resumed = createCapabilityRunnerdCodexTransport({
      runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: fakeCodex,
      codexArgs: fakeCodexArgs(root),
      stateDirectory: root,
      prpIdentity: { runnerInstanceId: "absent-runner", environmentLeaseId: "absent-lease", runId: "follow-up-run",
        normalizedSessionId: "absent-session", turnId: "follow-up-turn", itemId: "follow-up-item" },
      resumeProviderSession: { driverSessionId: "thread-saved", providerSessionId: "provider-saved" },
      ...(placement === "external" ? {
        readRunnerState: vi.fn(async () => { throw new Error("no runner state"); }),
        prepareExternalRunnerState: prepare,
        archiveExternalRunnerState: vi.fn(async () => { throw new Error("nothing to archive"); }),
      } : {}),
    });
    const failure = await resumed.transport.request("thread/read", {}).then(() => null, (error: unknown) => error);
    expect(failure).toBeInstanceOf(NativeRunnerResumeStateUnavailableError);
    expect(isRunnerResumeStateUnavailable(failure)).toBe(true);
    expect((failure as Error).message).toBe("PRP provider resume state is unavailable");
    await resumed.transport.close().catch(() => {});
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

it("cold resume reuses fresh run.attach snapshot across thread/read and thread/turns/list without extra session.snapshot commands", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-cold-resume-no-extra-snapshots-"));
  const identity = {
    runnerInstanceId: "cold-snap-runner",
    environmentLeaseId: "cold-snap-lease",
    runId: "run-1",
    normalizedSessionId: "cold-snap-session",
    turnId: "turn-1",
    itemId: "item-1",
  };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(root),
    stateDirectory: root,
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    runnerReconnectGraceMs: 2_000,
  };
  const first = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: identity });
  let resumed: ReturnType<typeof createCapabilityRunnerdCodexTransport> | undefined;
  try {
    const opened = await first.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
    const thread = opened.thread as { id: string; sessionId: string };
    await first.transport.close();

    const ackPhases: string[] = [];
    resumed = createCapabilityRunnerdCodexTransport({
      ...options,
      prpIdentity: { ...identity, runId: "run-2", turnId: "turn-2", itemId: "item-2" },
      resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
      measureOperation: async (phase, work) => {
        if (phase === "runner.transport.command_ack") ackPhases.push(phase);
        return work();
      },
    });
    const read = await resumed.transport.request("thread/read", { threadId: thread.id, includeTurns: false });
    expect(read.thread).toMatchObject({ id: thread.id, sessionId: thread.sessionId, turns: [] });
    // Let run.attach's own outbox events (session.resumed, session.capabilities.updated,
    // run.attached, provider_startup_ownership) commit between thread/read and thread/turns/list,
    // matching the driver's awaited ownership write on real boxes.
    await new Promise((resolveWait) => setTimeout(resolveWait, 50));
    const turns = await resumed.transport.request("thread/turns/list", {
      threadId: thread.id,
      sortDirection: "asc",
      itemsView: "notLoaded",
    });
    expect(turns).toEqual({ data: [], nextCursor: null });
    const resumedThread = await resumed.transport.request("thread/resume", { threadId: thread.id });
    expect(resumedThread.thread).toMatchObject({ id: thread.id, sessionId: thread.sessionId });

    // Only the single run.attach command_ack ran during recovery; zero post-attach session.snapshot commands.
    expect(ackPhases).toHaveLength(1);
    const control = JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8"));
    const commandTypes = (control.commands as Array<{ type: string }>).map(command => command.type);
    expect(commandTypes).toEqual(["run.attach"]);

    // A later explicit thread/read still queries live session.snapshot (single-use recovery cache is spent).
    const laterRead = await resumed.transport.request("thread/read", { threadId: thread.id, includeTurns: false });
    expect(laterRead.thread).toMatchObject({ id: thread.id, sessionId: thread.sessionId });
    expect(ackPhases).toHaveLength(2);
    const controlAfter = JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8"));
    expect((controlAfter.commands as Array<{ type: string }>).map(command => command.type)).toEqual([
      "run.attach",
      "session.snapshot",
    ]);

    // Same-run recovery (no fresh run.attach; usedAttachSnapshot === false) must retain
    // both live session.snapshot probes across thread/read and thread/turns/list.
    await resumed.transport.close();
    const sameRunAckPhases: string[] = [];
    const sameRun = createCapabilityRunnerdCodexTransport({
      ...options,
      prpIdentity: { ...identity, runId: "run-2", turnId: "turn-2", itemId: "item-2" },
      resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
      measureOperation: async (phase, work) => {
        if (phase === "runner.transport.command_ack") sameRunAckPhases.push(phase);
        return work();
      },
    });
    resumed = sameRun;
    const sameRunRead = await sameRun.transport.request("thread/read", { threadId: thread.id, includeTurns: false });
    expect(sameRunRead.thread).toMatchObject({ id: thread.id, sessionId: thread.sessionId });
    const sameRunTurns = await sameRun.transport.request("thread/turns/list", {
      threadId: thread.id,
      sortDirection: "asc",
      itemsView: "notLoaded",
    });
    expect(sameRunTurns).toEqual({ data: [], nextCursor: null });
    const sameRunControl = JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8"));
    const snapshotCommands = (sameRunControl.commands as Array<{ type: string }>).filter(
      command => command.type === "session.snapshot",
    );
    // 1 from the earlier explicit thread/read + 2 live recovery probes (thread/read and thread/turns/list).
    expect(snapshotCommands).toHaveLength(3);
  } finally {
    await Promise.allSettled([first.transport.close(), resumed?.transport.close()]);
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
