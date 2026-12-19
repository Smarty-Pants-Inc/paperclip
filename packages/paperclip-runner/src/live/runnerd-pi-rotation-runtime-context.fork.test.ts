import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { canonicalNativeRuntimeContextDigest, type NativeRuntimeContextSnapshot } from "../contracts/runtime-context.js";
import { inspectRetainedRunInstructions } from "../control-plane/durable-prp-control-plane.js";
import { assignedRuntimeContext, defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork (pi_rpc): a kept Pi session whose runs rotate the Runner's authority cold must carry each run's own
 * runtime grant (its runtime context and the instructions composed from it) into the run.attach the rotation sends.
 * The template seeds from the previous run's; upstream refreshes it for ACPX and Cursor Cloud only, so a Pi session kept
 * across runs kept its FIRST run's context in every later template, and a restart re-attach of a later run, which
 * compares the template's context digest with the run's own, never matched. A live warm Pi provider refuses a changed
 * profile, so only a cold rotation (the Runner relaunched, the provider not yet running) refreshes it. Real runnerd,
 * the fake app server as the Pi proxy, synthetic ids only.
 */

const identity = (run: string) => ({
  runnerInstanceId: "rotation-runner",
  environmentLeaseId: "rotation-lease",
  runId: `${run}-run`,
  normalizedSessionId: "rotation-session",
  turnId: `${run}-turn`,
  itemId: `${run}-item`,
});

type Journal = {
  identity?: { runId?: string };
  runAttachTemplate?: { provider?: { runtimeContext?: NativeRuntimeContextSnapshot | null; instructions?: string } };
  commands?: Array<{ type: string; status: string }>;
  committedEvents?: Array<{ eventType: string }>;
};

async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T | "timeout"> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<"timeout">(resolve => { timer = setTimeout(() => resolve("timeout"), ms); });
  try { return await Promise.race([promise, timeout]); } finally { clearTimeout(timer); }
}

/** A Pi session on this machine; each run's grant differs the way a run admitted later differs. */
async function piSession(...proxyOptions: string[]) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-pi-rotation-context-"));
  const skills = join(root, "skills"), bundle = join(root, "bundle");
  await mkdir(skills, { recursive: true });
  await mkdir(bundle, { recursive: true });
  await writeFile(join(bundle, "AGENTS.md"), "Work on the assigned task.\n");
  const calls = join(root, "calls.log");
  const proxy = join(root, "pi-proxy");
  const providerArgs = [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids", ...proxyOptions)];
  await writeFile(proxy, `#!/bin/sh\nexec ${providerArgs.map(arg => `'${arg.replaceAll("'", "'\\''")}'`).join(" ")}\n`, { mode: 0o700 });
  const first = assignedRuntimeContext(skills, bundle);
  const variant = (change: (context: Omit<NativeRuntimeContextSnapshot, "aggregateDigest">) => void, from: NativeRuntimeContextSnapshot) => {
    const { aggregateDigest: _prior, ...context } = structuredClone(from);
    change(context);
    return { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) } as NativeRuntimeContextSnapshot;
  };
  // After the first run: the agent's MCP set changes, then a skill's version.
  const mcpChanged = variant(context => { context.mcp = { assignmentSetId: "assigned-2", digest: "b".repeat(64), bindingId: "binding-2" }; }, first);
  const skillChanged = variant(context => { context.skills[0]!.versionId = "version-2"; context.skills[0]!.bundle.digest = "c".repeat(64); }, mcpChanged);
  // Then a release that changes only the runtime prompt's template (its revision and text).
  const promptChanged = variant(context => {
    const text = `${context.prompt.text}\nA sentence of the next release's runtime prompt.`;
    context.prompt = { revision: "paperclip-execution.next", text, digest: createHash("sha256").update(text).digest("hex") };
  }, skillChanged);
  const instructions = (run: string) => `Run ${run}: read ${bundle}/AGENTS.md before you start.`;
  const journalPath = join(root, "control-plane", "control-plane-state.json");
  const journal = async () => JSON.parse(await readFile(journalPath, "utf8")) as Journal;
  const callLog = async () => (await readFile(calls, "utf8").catch(() => "")).split(/\r?\n/);
  const count = async (method: string) => (await callLog()).filter(line => line === method).length;
  const open = (run: string, runtimeContext: NativeRuntimeContextSnapshot) => createCapabilityRunnerdCodexTransport({
    provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), piProxyPath: proxy, piRpcModel: "example/model",
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 2_000,
    prpIdentity: identity(run), runtimeContext, baseInstructions: instructions(run),
  });
  /** One turn of the run, run to its end (the fake completes it). */
  const turn = async (bundleOfRun: ReturnType<typeof open>, text: string) => {
    const before = (await journal()).committedEvents?.filter(event => event.eventType === "turn.completed").length ?? 0;
    await bundleOfRun.transport.request("turn/start", { input: [{ type: "text", text }] });
    await vi.waitFor(async () => expect((await journal()).committedEvents?.filter(event => event.eventType === "turn.completed").length ?? 0)
      .toBeGreaterThan(before), { timeout: 15_000 });
  };
  const cleanup = async () => {
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  };
  return { root, contexts: { first, mcpChanged, skillChanged, promptChanged }, instructions, journal, count, open, turn, cleanup };
}

// The fixture delays the reply to thread/resume, where the Pi proxy reads the saved
// history before starting Pi. The actual Runner, startup deadline and run.attach are live.
it.each(["slow read", "silent", "stop"])("a settled Pi session during run.attach: %s", async scenario => {
  const session = await piSession("--thread-resume-delay-ms", scenario === "silent" ? "70000" : "26000",
    ...(scenario === "stop" ? ["--stall-first-thread-resume-ms", "70000"] : []));
  const first = session.open("first", session.contexts.first);
  let next: ReturnType<typeof session.open> | undefined;
  try {
    const { thread } = await first.transport.request("thread/start", { cwd: session.root, model: "example/model",
      baseInstructions: session.instructions("first") }) as { thread: { id: string } };
    await session.turn(first, "Save this turn.");
    await first.transport.close();
    next = session.open("second", session.contexts.first);
    const resume = next.transport.request("thread/read", { threadId: thread.id });
    if (scenario === "stop") {
      // The fixture writes this marker only after the slow read, beyond the old deadline.
      // A failed or completed attach before that point is not a Stop during the extension.
      let settled = false;
      const outcome = resume.catch((error: unknown) => error).finally(() => { settled = true; });
      await vi.waitFor(async () => {
        if (!settled) expect(await readFile(join(session.root, "fake-thread-resume-stalled"), "utf8")).toBe("stalled");
      }, { timeout: 45_000, interval: 100 });
      if (settled) throw new Error("run.attach ended before Stop", { cause: await outcome });
      const closing = next.transport.close("stop during resume").catch(() => undefined);
      // Admission must stop without waiting for the provider deadline. Process cleanup has its own grace.
      expect(await withTimeout(outcome, 2_000)).toMatchObject({ message: expect.stringContaining("transport closed while waiting for run.attach") });
      await closing;
      expect(next.evidence().runnerExited).toBe(true);
    } else if (scenario === "silent") {
      await expect(resume).rejects.toThrow(/PRP command run.attach failed: .*Codex thread\/resume response timed out/);
    } else {
      expect((await resume).thread).toMatchObject({ id: thread.id });
      expect((await session.journal()).commands).toContainEqual(expect.objectContaining({ type: "run.attach", status: "completed" }));
    }
    expect(await session.count("thread/resume")).toBe(1);
    expect(await session.count("thread/start")).toBe(1);
    expect(await session.count("turn/start")).toBe(1);
  } finally {
    await next?.transport.close().catch(() => undefined);
    await first.transport.close().catch(() => undefined);
    await session.cleanup();
  }
}, 100_000);

it("does not grant a fresh Pi thread the resume budget", async () => {
  const session = await piSession("--thread-start-delay-ms", "26000");
  const first = session.open("first", session.contexts.first);
  try {
    await expect(first.transport.request("thread/start", { cwd: session.root, model: "example/model",
      baseInstructions: session.instructions("first") })).rejects.toThrow(/Codex thread\/start response timed out/);
    expect(await session.count("turn/start")).toBe(0);
  } finally {
    await first.transport.close().catch(() => undefined);
    await session.cleanup();
  }
}, 65_000);

it("carries each run's own runtime grant through three cold rotations of a kept Pi session, so the last run's restart re-attach matches", async () => {
  const session = await piSession();
  const opened: Array<ReturnType<typeof session.open>> = [];
  try {
    const { first, mcpChanged, skillChanged, promptChanged } = session.contexts;
    const firstRun = session.open("first", first);
    opened.push(firstRun);
    const thread = (await firstRun.transport.request("thread/start", { cwd: session.root, model: "example/model",
      baseInstructions: session.instructions("first") })).thread as { id: string };
    await session.turn(firstRun, "First turn.");
    expect((await session.journal()).runAttachTemplate?.provider?.runtimeContext?.aggregateDigest).toBe(first.aggregateDigest);
    await firstRun.transport.close();

    // Cold rotations: the MCP set changes, then a skill version, then nothing, then only the runtime prompt (a release).
    for (const [run, context] of [["second", mcpChanged], ["third", skillChanged], ["fourth", skillChanged], ["fifth", promptChanged]] as const) {
      const next = session.open(run, context);
      opened.push(next);
      expect((await next.transport.request("thread/read", { threadId: thread.id })).thread).toMatchObject({ id: thread.id });
      const journal = await session.journal();
      expect(journal.identity?.runId).toBe(`${run}-run`);
      // The rotation's run.attach carries this run's own grant, not the first run's.
      expect(journal.runAttachTemplate?.provider?.runtimeContext?.aggregateDigest).toBe(context.aggregateDigest);
      expect(journal.runAttachTemplate?.provider?.instructions).toContain(`Run ${run}:`);
      // A restart re-attach of this run compares the template's digest with the run's own: it matches.
      expect(inspectRetainedRunInstructions(journal, { runId: `${run}-run`, normalizedSessionId: "rotation-session",
        runtimeContextDigest: context.aggregateDigest })).toContain(`Run ${run}:`);
      await session.turn(next, `Turn of the ${run} run.`);
      // Runnerd took the changed profile on the cold attach: its durable Pi profile holds this run's instructions.
      const providerState = JSON.parse(await readFile(join(session.root, "runner", "codex-provider-state.json"), "utf8")) as { config?: { instructions?: string } };
      expect(providerState.config?.instructions).toContain(`Run ${run}:`);
      await next.transport.close();
    }
    // The same provider session throughout: one thread start, every run's turn once.
    expect(await session.count("thread/start")).toBe(1);
    expect(await session.count("turn/start")).toBe(5);
  } finally {
    await Promise.allSettled(opened.map(bundle => withTimeout(bundle.transport.close(), 5_000)));
    await session.cleanup();
  }
}, 180_000);

it("never pushes a changed grant into a live warm Pi provider: the warm attach keeps the running profile and the run goes on", async () => {
  const session = await piSession();
  const firstRun = session.open("first", session.contexts.first);
  try {
    const thread = (await firstRun.transport.request("thread/start", { cwd: session.root, model: "example/model",
      baseInstructions: session.instructions("first") })).thread as { id: string };
    await session.turn(firstRun, "First turn.");
    // The next run attaches to the live provider with a changed grant. Runnerd refuses a changed profile for a running
    // provider, so the attachment must not send it: it keeps the running profile (refreshed at the next cold rotation).
    const warm = firstRun.transport as unknown as { attachRun(input: { runId: string; turnId: string; itemId: string;
      currentRunGrant?: { runtimeContext: NativeRuntimeContextSnapshot | null; instructions: string } }): Promise<void> };
    await warm.attachRun({ ...identity("second"), currentRunGrant: { runtimeContext: session.contexts.mcpChanged, instructions: session.instructions("second") } });
    await session.turn(firstRun, "Turn of the second run.");
    const journal = await session.journal();
    expect(journal.identity?.runId).toBe("second-run");
    expect(journal.runAttachTemplate?.provider?.runtimeContext?.aggregateDigest).toBe(session.contexts.first.aggregateDigest);
    const providerState = JSON.parse(await readFile(join(session.root, "runner", "codex-provider-state.json"), "utf8")) as { config?: { instructions?: string } };
    expect(providerState.config?.instructions).toContain("Run first:");
    expect(await session.count("thread/start")).toBe(1);
    expect(await session.count("turn/start")).toBe(2);
    expect((await firstRun.transport.request("thread/read", { threadId: thread.id })).thread).toMatchObject({ id: thread.id });
  } finally {
    await withTimeout(firstRun.transport.close(), 5_000).catch(() => undefined);
    await session.cleanup();
  }
}, 180_000);
