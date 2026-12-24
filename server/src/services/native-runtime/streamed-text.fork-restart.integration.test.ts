import { spawn } from "node:child_process";
import { readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport, readRunnerdArtifactBinding, type DurablePrpControlPlane, type NativeSessionBackend, type PrpEvent, type RunnerProcessHandle } from "../../vendor/paperclip-runner/index.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { coldStreamLog } from "../../__tests__/helpers/streamed-text-log.js";
import { runnerApplicationFrontier } from "./runner-turn-frontier.js";

// The same real driver and backend as the server, without an external model.
const src = new URL("../../../../packages/paperclip-runner/src/", import.meta.url);
const { makeDriver } = await import(new URL("drivers/codex/codex-app-server-driver.test-support.ts", src).href);
const { HarnessDriverBackend } = await import(new URL("backends/harness-driver-backend.ts", src).href);
const text = (events: PrpEvent[]) => events.filter(e => e.eventType === "item.delta").map(e => e.payload.text).join("");
const count = 24;
const expected = Array.from({ length: count }, (_, i) => `still computing ${i} `).join("");
const setting = "PAPERCLIP_RUN_EVENT_COALESCE_MS";

describeEmbeddedPostgres("streamed text on the native controller", () => {
  const fixture = nativeRestartFixture();
  const previous = process.env.PAPERCLIP_TEST_PREVIOUS_RUNNERD;
  for (const action of ["stream-off", "stream-on", "off", "stop", "restart", "rollback", "cancel-off", "cancel", "quiet"] as const) {
    if (action === "rollback" && !previous) continue;
    realProcessIt(`keeps the pending provider FIFO exactly once on ${action}`, async () => {
      const f = await fixture.seedRun(`fifo-${action}`);
      const { db, issueId, runId, native } = f;
      const { companyId, agentId, runtimeRoot } = fixture.current;
      const root = resolve(runtimeRoot, runId);
      const options = fixture.transportOptions(f, root);
      const sourceInstanceId = native.runnerInstanceId;
      const identity = { companyId, agentId, runId, issueId, sessionId: native.normalizedSessionId };
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const binding = { ...identity, sourceInstanceId, controlPlaneSourceInstanceId: `${sourceInstanceId}:control`,
        completionContractId: run!.completionContractId!, completionContractSha256: run!.completionContractSha256! };
      const live: PrpEvent[] = [];
      const cancelling = action === "cancel" || action === "cancel-off";
      let cancelOnFirst: (() => void) | undefined;
      const unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
        if (event.type !== "heartbeat.run.event" || event.payload.runId !== runId) return;
        const value = event.payload.payload as { prpEvent?: PrpEvent } | undefined;
        if (value?.prpEvent) {
          live.push(value.prpEvent);
          if (value.prpEvent.eventType === "item.delta" && cancelOnFirst) {
            const cancel = cancelOnFirst;
            cancelOnFirst = undefined;
            cancel();
          }
        }
      });
      const port = new PaperclipControlPlanePort(db, binding);
      await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
      const original = process.env[setting];
      const restarting = action === "restart" || action === "rollback";
      const whole = action === "stream-off" || action === "stream-on";
      const interval = action.endsWith("off") ? "0" : restarting ? "1000" : "200";
      process.env[setting] = interval;
      const gate = resolve(root, "start-output");
      const children: ReturnType<typeof spawn>[] = [];
      let core!: DurablePrpControlPlane;
      const bundle = createRunnerdCodexTransport({ ...options, joinStreamedText: true,
        codexArgs: [...options.codexArgs, ...(whole ? ["--stream-twin"] : ["--hold-turn", "--held-output", "--held-output-count", String(count), "--held-output-release-file", gate])],
        runnerReconnectGraceMs: 5_000,
        controlPlaneRegistration: authority => {
          core = authority;
          return options.controlPlaneRegistration(authority);
        },
        runnerProcessLauncher: spec => {
          expect(spec.environment[setting]).toBe(interval);
          const args = [...spec.args];
          let binary = spec.command;
          if (action === "rollback" && children.length === 1) {
            binary = previous!;
            const artifact = readRunnerdArtifactBinding(binary);
            core.acceptRelaunchedRunner(spec.nativeRunner!.ticket, artifact);
            const index = args.indexOf("--runner-digest");
            expect(index).toBeGreaterThan(0);
            args[index + 1] = artifact.digest;
            console.info("rollback reader", artifact.digest);
          }
          const child = spawn(binary, args, { cwd: spec.cwd, env: spec.environment, stdio: "ignore" });
          children.push(child);
          return { child, completion: new Promise<Awaited<RunnerProcessHandle["completion"]>>((ok, fail) => {
            child.once("error", fail);
            child.once("exit", (code, signal) => ok({ code, signal, stdout: "", stderr: "" }));
          }), isExitConfirmed: () => child.exitCode !== null || child.signalCode !== null };
        },
      });
      const backend: NativeSessionBackend = new HarnessDriverBackend(makeDriver([], { transportFactory: () => bundle.transport,
        runnerInstanceId: sourceInstanceId }));
      try {
        const session = await backend.openSession({ identity, workingDirectory: root });
        let admitted = "", atCancel = "", released = 0, cancelMs = 0;
        const consume = (async () => {
          const signal = new AbortController().signal;
          const pending = [];
          for await (const event of session.events()) {
            if (event.eventType === "item.delta") {
              if (cancelling) admitted += event.payload.text;
              const receipt = port.appendEvent(event, { signal, streaming: true });
              void receipt.catch(() => undefined);
              pending.push(receipt);
              continue;
            }
            port.flushStreamingEvents();
            await Promise.all(pending.splice(0));
            await port.appendEvent(event);
            if (["turn.interrupted", "turn.cancelled", "turn.completed", "turn.failed"].includes(event.eventType)) break;
          }
        })();
        void consume.catch(() => undefined);
        let cancellation: Promise<void> | undefined;
        if (cancelling) cancelOnFirst = () => {
          atCancel = admitted;
          cancelMs = performance.now() - released;
          cancellation = session.cancel!({ signal: new AbortController().signal, reason: "Cancel mid-reply" }).cleanup;
          void cancellation.catch(() => undefined);
        };
        const { turnId } = await session.startTurn({ message: { role: "user", text: "Stream a partial answer." } });
        if (!whole) {
          await waitForCondition("durable turn start", () => core.store.state.committedEvents.some(e => e.eventType === "turn.started"));
          released = performance.now();
          await writeFile(gate, "release", { flag: "wx" });
        }
        if (cancelling) {
          await waitForCondition("cancel on the first published fragment", () => cancellation !== undefined);
          await cancellation;
        } else if (action === "quiet") {
          await waitForCondition("hold expires without further output", () => core.store.state.committedEvents.some(e =>
            e.eventType === "item.delta" && JSON.stringify(e.envelope).includes(`still computing ${count - 1} `)));
          console.info("quiet tail received after release (ms)", performance.now() - released);
        } else if (!whole && interval === "0") {
          await waitForCondition("uncombined output", () => text(live) === expected);
        } else if (!whole) {
          await waitForCondition("unhanded text in provider FIFO", async () => {
            const state = JSON.parse(await readFile(resolve(root, "runner/codex-provider-state.json"), "utf8"));
            return state.pendingEvents.some((event: PrpEvent) => event.eventType === "item.delta" &&
              String(event.payload.text).endsWith(`still computing ${count - 1} `));
          });
          expect(core.store.state.committedEvents.filter(event => event.eventType === "item.delta").length).toBeLessThanOrEqual(1);
        }
        if (restarting) {
          expect(children[0]!.kill("SIGKILL")).toBe(true);
          await waitForCondition("runner recovered its held text", () => children.length === 2 && text(live) === expected);
        }
        if (!whole && !cancelling) await session.interrupt!({ turnId, reason: "Stop mid-reply" });
        await consume;
        expect(children).toHaveLength(restarting ? 2 : 1);
        const committed = core.store.state.committedEvents;
        expect(committed.map(event => event.sourceSeq)).toEqual(committed.map((_, index) => index + 1));
        const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);
        const stored = rows.flatMap(row => row.payload?.prpEvent ? [row.payload.prpEvent as PrpEvent] : []);
        console.info("partial bytes", action, text(live).length, text(stored).length, committed.filter(e => e.eventType === "item.delta").length);
        expect(text(live)).toBe(text(stored));
        if (whole) {
          for (const item of ["twin-reasoning", "twin-progress"]) {
            const deltas = stored.filter(e => e.eventType === "item.delta" && e.itemId === item);
            const body = Array.from({ length: 600 }, (_, i) => item === "twin-reasoning" ?
              `reasoning part ${String(i).padStart(4, "0")} / ` : `w${i} 再開\n`).join("");
            console.info("canonical", action, item, deltas.length, Buffer.byteLength(text(deltas)));
            expect(text(deltas) === body).toBe(true);
            if (action === "stream-off") expect(deltas).toHaveLength(600);
            else expect(deltas.length).toBeLessThanOrEqual(60);
          }
          const synthetic = text(stored.filter(e => e.itemId === "twin-secret"));
          console.info("synthetic masks", action, synthetic.match(/\[REDACTED[^\]]*\]/g)?.length ?? 0);
        } else {
          const raw = committed.filter(e => e.eventType === "item.delta").map(e =>
            (e.envelope.payload as {payload: {text: string}}).payload.text).join("");
          expect(raw).toBe(expected);
          if (cancelling) {
            // A system cancel keeps the already admitted prefix only. Even on
            // an unbatched run later provider facts are deliberately fenced.
            expect(atCancel.length).toBeGreaterThan(0);
            expect(expected.startsWith(atCancel)).toBe(true);
            expect(text(stored)).toBe(atCancel);
            const cold = await coldStreamLog(db, identity);
            expect(text(cold.events)).toBe(atCancel);
            console.info("cancel cutoff", action, { cancelMs, admitted: atCancel.length, raw: raw.length });
            return;
          }
          expect(text(stored)).toBe(expected);
        }
        expect(stored.map(e => e.sourceSeq)).toEqual(stored.map((_, i) => i + 1));
        const resumed = new PaperclipControlPlanePort(db, binding);
        const replay = { events: [] as PrpEvent[] };
        while (replay.events.length < stored.length) {
          const page = await resumed.replayEvents({ runId, sourceInstanceId, afterSourceSeq: replay.events.length, limit: 200 });
          expect(page.highestContiguousSourceSeq).toBeGreaterThan(replay.events.length);
          replay.events.push(...page.events);
          expect(page.highestContiguousSourceSeq).toBe(replay.events.length);
        }
        expect(text(replay.events)).toBe(text(stored));
        expect((await runnerApplicationFrontier(db, identity, sourceInstanceId))?.sourceSeq).toBeGreaterThan(0);
        const cold = await coldStreamLog(db, identity);
        expect(text(cold.events)).toBe(text(stored));
        expect(cold.events).toEqual(stored);
        if (process.env.COAL_TEST_OUTPUT) {
          const view = cold.events.filter(e => ["twin-progress", "twin-reasoning", "held-output"].includes(e.itemId ?? ""));
          await writeFile(resolve(process.env.COAL_TEST_OUTPUT, `${action}.json`), JSON.stringify(view), { flag: "wx" });
        }
        console.info("verified stream", action, runId, stored.length, stored.filter(e => e.eventType === "item.delta").length);
      } finally {
        if (original === undefined) delete process.env[setting];
        else process.env[setting] = original;
        unsubscribe();
        await bundle.transport.close().catch(() => undefined);
        for (const child of children) if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await db.$client.end();
      }
    // The first case also starts the database and the Runner for the whole file.
    }, 120_000);
  }
});
