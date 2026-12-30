import { spawn } from "node:child_process";
import { resolve } from "node:path";
import { asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { coldStreamLog } from "./helpers/streamed-text-log.js";
import { connectSyntheticRunner, type Frame, type SyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import { createRunnerdCodexTransport, DurablePrpControlPlane, type NativeSessionBackend, type PrpEvent, type RunnerProcessHandle } from "../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";

// Fork. A Runner may leave out messages of a running tool that equal the one before, and then says beside the next message of
// that tool how many there were, the first and the last. The run's row keeps that number beside the event, never in it, so the
// event and its checksum are what a server without this makes of it. The message's content stays closed: a field it doesn't
// know is refused. Real control plane, driver, database and log writer; the Runner on the other end of the socket is
// synthetic, because no Runner leaves messages out yet.
const src = new URL("../../../packages/paperclip-runner/src/", import.meta.url);
const { makeDriver } = await import(new URL("drivers/codex/codex-app-server-driver.test-support.ts", src).href);
const { HarnessDriverBackend } = await import(new URL("backends/harness-driver-backend.ts", src).href);

const repeated = { count: 49, firstAt: "2026-12-24T07:00:00.020Z", lastAt: "2026-12-24T07:00:00.980Z" };
const tool = (phase: "started" | "progressed" | "completed", extra: Record<string, unknown> = {}) => [`tool.execution.${phase}`, {
  schema: "paperclip.tool.execution.v1", executionId: "call-1", transport: "dynamic", operation: "unknown", name: "codemode",
  target: null, namespace: null, readOnly: null, status: phase === "completed" ? "completed" : "running", durationMs: null, exitCode: null,
  progress: null, output: "", outputBytes: 0, outputTruncated: false, outputDigest: `sha256:${"e3b0c442".repeat(8)}`, ...extra }] as const;

type Row = typeof heartbeatRunEvents.$inferSelect;
interface Seen {
  failure: unknown;
  /** Why the Runner stopped talking to the server before the turn ended. */
  runnerEnd: string | null;
  stored: PrpEvent[]; tools: Row[]; rowsNow(): Promise<Row[]>; archived(): Promise<PrpEvent[]>;
  /** The same event once more, as a server gets it that takes the run over: without a number, or with this one. */
  again(event: PrpEvent, count?: number): Promise<unknown>;
}
const eventOf = (row: Row) => row.payload!.prpEvent as PrpEvent;

describeEmbeddedPostgres("the number of equal messages a Runner left out", () => {
  const fixture = nativeRestartFixture();

  /** One turn whose Runner sends these messages, each with what stands beside its content; its rows and its log. */
  async function turn(name: string, messages: ReadonlyArray<readonly [readonly [string, Record<string, unknown>], Record<string, unknown>?]>,
    read: (seen: Seen) => Promise<void>) {
    const f = await fixture.seedRun(name);
    const { db, issueId, runId, native } = f;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const root = resolve(runtimeRoot, runId);
    const identity = { companyId, agentId, runId, issueId, sessionId: native.normalizedSessionId };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const port = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: native.runnerInstanceId,
      controlPlaneSourceInstanceId: `${native.runnerInstanceId}:control`, completionContractId: run!.completionContractId!,
      completionContractSha256: run!.completionContractSha256! });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId: native.runnerInstanceId });
    const process = spawn("sleep", ["120"], { stdio: "ignore" });
    let runner: SyntheticRunner | undefined, runnerEnd: string | null = null;
    const work = async (launch: { connection: { connectUrl?: string }; ticket: string; identity: Parameters<typeof connectSyntheticRunner>[2]; runnerVersion: string; runnerDigest: string }) => {
      runner = await connectSyntheticRunner(launch.connection.connectUrl!, launch.ticket, launch.identity, { version: launch.runnerVersion, digest: launch.runnerDigest });
      let sourceSeq = 0;
      const send = ([eventType, payload]: readonly [string, Record<string, unknown>], beside: Record<string, unknown> = {}) => {
        const id = launch.identity;
        sourceSeq += 1;
        runner!.send({ protocol: "paperclip.runner", version: 1, kind: "event", ...id, payload: { schema: "paperclip.prp.event.v1", schemaVersion: 1,
          sourceEventId: `${id.runnerInstanceId}:${sourceSeq}`, sourceSeq, sourceInstanceId: id.runnerInstanceId, sourceKind: "runner", runId: id.runId,
          normalizedSessionId: id.normalizedSessionId, turnId: id.turnId, itemId: id.itemId, eventType, priority: 0,
          emittedAt: "2026-12-24T07:00:01.000Z", payload, ...beside } });
      };
      const session = { threadId: "thread-1", sessionId: "provider-1", driverSessionId: "thread-1", providerSessionId: "provider-1" };
      // What waited for the Runner comes with the welcome, the rest one by one.
      const welcome = runner.received[0]!.payload as { pendingCommands?: Frame[] };
      const waiting = (welcome.pendingCommands ?? []).map(payload => ({ payload }) as Frame);
      for (;;) {
        const command = waiting.shift() ?? await runner.nextCommand(60_000);
        const type = String((command.payload as { type?: string }).type);
        if (type === "session.open") {
          runner.answer(command, { status: "opened", ...session });
          send(["session.started", { ...session, runtimeIdentity: { executionKind: "remote_service" } }]);
        } else if (type === "turn.start") {
          runner.answer(command, { providerTurnId: "provider-turn-1" });
          send(["turn.started", { providerTurnId: "provider-turn-1" }]);
          for (const [message, beside] of messages) send(message, beside);
          send(["turn.completed", { providerTurnId: "provider-turn-1", status: "completed" }]);
        } else runner.answer(command, { status: "completed", ...session });
      }
    };
    const bundle = createRunnerdCodexTransport({ ...fixture.transportOptions(f, root), runnerProcessLauncher: spec => {
      void work(spec.nativeRunner as unknown as Parameters<typeof work>[0]).catch(error => { runnerEnd = String(error); });
      return { child: process, completion: new Promise<Awaited<RunnerProcessHandle["completion"]>>(ok => {
        process.once("exit", (code, signal) => ok({ code, signal, stdout: "", stderr: "" }));
      }), isExitConfirmed: () => process.exitCode !== null || process.signalCode !== null };
    } });
    const backend: NativeSessionBackend = new HarnessDriverBackend(makeDriver([], { transportFactory: () => bundle.transport,
      runnerInstanceId: native.runnerInstanceId }));
    try {
      const session = await backend.openSession({ identity, workingDirectory: root });
      let failure: unknown = null;
      const consumed = (async () => {
        for await (const event of session.events()) {
          await port.appendEvent(event);
          if (["turn.completed", "turn.failed"].includes(event.eventType)) return;
        }
      })().catch(error => { failure = error; });
      await session.startTurn({ message: { role: "user", text: "Work." } }).catch(error => { failure ??= error; });
      await Promise.race([consumed, waitForCondition("the turn to end", () => failure !== null || runnerEnd !== null, 20_000)]);
      const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
      const stored = rows.flatMap(row => row.payload?.prpEvent ? [row.payload.prpEvent as PrpEvent] : []);
      const again = (event: PrpEvent, count?: number) => port.appendEvent(count === undefined ? event
        : { ...event, runnerDelivery: { ...event.runnerDelivery!, repeated: { ...repeated, count } } });
      return await read({ failure, runnerEnd, stored, tools: rows.filter(row => row.eventType.startsWith("tool.")), again,
        rowsNow: async () => (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq))),
        archived: async () => (await coldStreamLog(db, identity)).events });
    } finally {
      runner?.close();
      process.kill("SIGKILL");
      await bundle.transport.close().catch(() => undefined);
      await db.$client.end();
    }
  }

  realProcessIt("stands in the row beside the event, and what comes again is a repeat with and without it", async () => {
    await turn("count", [[tool("started")], [tool("progressed")], [tool("progressed"), { debug: { repeated } }],
      [tool("completed"), { debug: { repeated: { ...repeated, count: 3 } } }]], async ({ failure, tools, stored, rowsNow, again, archived }) => {
      expect(failure).toBeNull();
      process.stdout.write(`OBS ${JSON.stringify(tools.map(row => row.payload!.repeated ?? null))}\n`);
      expect(tools.map(row => eventOf(row).payload)).toEqual([tool("started"), tool("progressed"), tool("progressed"), tool("completed")].map(([, payload]) => payload));
      expect(tools.map(row => row.payload!.repeated)).toEqual([undefined, undefined, repeated, { ...repeated, count: 3 }]);
      for (const row of tools) expect(row.sourcePayloadSha256).toBe(nativeSha256(eventOf(row)));
      const before = await rowsNow();
      const [, without, withNumber] = tools.map(eventOf);
      for (const [event, count] of [[withNumber!, undefined], [without!, 5], [withNumber!, 49], [withNumber!, 7]] as const) {
        expect(await again(event, count)).toMatchObject({ disposition: "duplicate" });
      }
      expect(await rowsNow()).toEqual(before);
      expect(await archived()).toEqual(stored);
    });
  }, 60_000);

  realProcessIt("leaves every other row as it was, also when what stands beside the message is no number", async () => {
    const plain = { count: 2, firstAt: "yesterday", lastAt: repeated.lastAt };
    await turn("plain", [[tool("started")], [tool("progressed"), { debug: { repeated: plain } }],
      [tool("progressed"), { debug: { repeated: { ...repeated, count: 0 } } }], [tool("progressed"), { debug: { other: 1 } }], [tool("completed")]], async ({ failure, tools }) => {
      expect(failure).toBeNull();
      expect(tools).toHaveLength(5);
      for (const row of tools) {
        expect(Object.keys(row.payload!)).toEqual(["prpEvent"]);
        expect(Object.keys(eventOf(row)).sort()).toEqual(["emittedAt", "eventType", "itemId", "normalizedSessionId", "payload", "priority", "runId",
          "runnerDelivery", "schema", "schemaVersion", "sourceEventId", "sourceInstanceId", "sourceKind", "sourceSeq", "turnId"]);
        expect(Object.keys(eventOf(row).runnerDelivery!).sort()).toEqual(["ordinal", "sourceEventId", "sourceSeq"]);
      }
    });
  }, 60_000);

  realProcessIt("still refuses a field it doesn't know in the message itself", async () => {
    await turn("unknown", [[tool("started")], [tool("progressed", { repeated })], [tool("completed")]], async ({ runnerEnd, rowsNow }) => {
      expect(runnerEnd).toContain("controller closed the connection");
      const tools = async () => (await rowsNow()).filter(row => row.eventType.startsWith("tool.")).map(row => row.eventType);
      await expect.poll(tools, { timeout: 5_000 }).toEqual(["tool.execution.started"]);
    });
  }, 60_000);

  // Green before this change too: a server that does not know the number keeps the Runner's message whole, so the same one is a repeat.
  realProcessIt("takes the Runner's message again after a restart, with what stands beside it", async () => {
    const stateDirectory = resolve(fixture.current.runtimeRoot, "again");
    const identity = { runnerInstanceId: "runner-1", environmentLeaseId: "lease-1", runId: "run-1", normalizedSessionId: "session-1", turnId: "turn-1", itemId: "item-1" };
    const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const [eventType, payload] = tool("progressed");
    const message = { protocol: "paperclip.runner", version: 1, kind: "event", ...identity, payload: { schema: "paperclip.prp.event.v1", schemaVersion: 1,
      sourceEventId: "runner-1:1", sourceSeq: 1, sourceInstanceId: "runner-1", sourceKind: "runner", runId: "run-1", normalizedSessionId: "session-1",
      turnId: "turn-1", itemId: "item-1", eventType, priority: 2, emittedAt: "2026-12-24T07:00:01.000Z", payload, debug: { repeated } } };
    for (const deliveries of [1, 2]) {
      const core = new DurablePrpControlPlane({ stateDirectory, identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest });
      try {
        await core.start();
        const runner = await connectSyntheticRunner(core.connectUrl, core.issueBootstrapTicket(), identity, build);
        runner.send(message);
        await expect.poll(() => core.store.state.committedEvents.map(event => event.deliveryCount), { timeout: 5_000 }).toEqual([deliveries]);
        expect(core.store.state.committedEvents[0]!.envelope).toEqual(message);
        runner.close();
      } finally { await core.stop(); }
    }
  }, 60_000);
});
