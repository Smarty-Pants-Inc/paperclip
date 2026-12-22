// Fork: a retained Pi conversation is not a failed provider just because a new Runner never signed in.
import { cp, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { requestTaskRetry } from "../task-retry.js";
import { settleUnrecoverableExecutions, deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "./native-terminal-hold.js";
import { issueService } from "../issues.js";
import { once } from "node:events";
import { createServer } from "node:net";
import { WebSocketServer } from "ws";
import { eq, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRunEvents, nativeRunFinalizations, issues } from "@paperclipai/db";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { heartbeatService } from "../heartbeat.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { connectRunnerPrpIngress } from "../../realtime/runner-prp-outbound.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";

describeEmbeddedPostgres("Pi resume before Runner authentication", () => {
  let starts = 0, failures = 0, stop = false, marker = "", lostEndpoint = false;
  let stopped: Promise<unknown> | undefined;
  const failedLaunches: Array<{ connections: number; commands: string[] }> = [];
  const task = piCrashFixture(async ({ execution, db, root }) => {
    const { companyId, runId } = execution.binding;
    const copy = join(root, "saved-before-sign-in");
    if (starts === 1 && failures) {
      const controller = join(root, execution.session.normalizedSessionId!);
      const source = JSON.parse(await readFile(join(controller, "control-plane", "control-plane-state.json"), "utf8"));
      expect(await restoreNativeRunnerCheckpoint(db, { ...execution.binding, runId: source.identity.runId }, controller,
        execution.session.normalizedSessionId!)).toBeTruthy();
    }
    if (starts === 1 && failures === 2) {
      // A different local allocation holds the original turn's exact state.
      // On the person's Retry, start from that copy, not the failed Runner root.
      await cp(join(root, execution.session.normalizedSessionId!), copy, { recursive: true, errorOnExist: true, force: false });
    }
    return { ...(starts === 3 && failures === 2 ? { stateDirectory: copy } : {}), controlPlaneRegistration: async authority => {
      await registerNativeRunnerCheckpoint({ db, binding: execution.binding, bootId: (await currentNativeControllerIdentity()).bootId, authority });
      starts++;
      if (lostEndpoint && starts === 3) {
        // Fail the second endpoint acquisition before another Runner can start.
        await readFile(join(root, "missing-ingress-endpoint"));
      }
      if (starts === 1 || starts > failures + 1) return registerRunnerPrpAuthority({ companyId, runId, authority });
      // A real Runner listens on one port. The advertised endpoint accepts
      // the WebSocket elsewhere but never sends a PRP greeting.
      const port = createServer().listen(0, "127.0.0.1");
      await once(port, "listening");
      const address = port.address();
      if (!address || typeof address === "string") throw new Error("missing port");
      await new Promise<void>(resolve => port.close(() => resolve()));
      const stalled = new WebSocketServer({ host: "127.0.0.1", port: 0 });
      await once(stalled, "listening");
      const bound = stalled.address();
      if (!bound || typeof bound === "string") throw new Error("missing endpoint");
      if (stop) stalled.once("connection", () => {
        stopped = (async () => {
          const [task] = await db.select().from(issues).where(eq(issues.id, execution.binding.issueId));
          await heartbeatService(db).cancelRun(runId, "Stopped", {
            resultJson: { cancelledByActorType: "user", cancelledByUserId: task!.responsibleUserId },
          });
        })();
      });
      let outbound: ReturnType<typeof connectRunnerPrpIngress>;
      return {
        connection: { mode: "listen", listenAddress: "127.0.0.1", listenPort: address.port, listenPath: `/api/runner/v1/connect/${runId}` },
        activate() {
          const endpoint: RunnerIngressEndpoint = { kind: "ssh_loopback_websocket", websocketUrl: `ws://127.0.0.1:${bound.port}/`,
            secretHeaders: [], generation: "local", close: async () => {}, refresh: async () => endpoint };
          outbound = connectRunnerPrpIngress({ authority, endpoint, startupDeadlineMs: stop ? 5_000 : 400 });
        },
        ready: () => outbound.ready,
        get failure() { return outbound?.failure; },
        startupFailureCode: "runner_ingress_unavailable",
        release: async () => {
          await outbound?.close();
          if (marker === "new generation") {
            await db.update(nativeRunFinalizations).set({ controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1`,
              leaseOwner: randomUUID() }).where(eq(nativeRunFinalizations.runId, runId));
          } else if (marker === "restore committed") {
            await restoreNativeRunnerCheckpoint(db, execution.binding, join(root, execution.session.normalizedSessionId!),
              execution.session.normalizedSessionId!);
          } else if (marker) {
            const path = authority.store.path;
            await rename(path, `${path}.previous`);
            if (marker !== "marker gone") {
              const other = JSON.parse(await readFile(`${path}.previous`, "utf8"));
              other.identity[marker === "other run" ? "runId" : "normalizedSessionId"] = randomUUID();
              await writeFile(path, JSON.stringify(other), { mode: 0o600 });
            }
          }
          const { connectionCount, commands } = authority.store.state;
          failedLaunches.push({ connections: connectionCount, commands: commands.map(c => `${c.type}:${c.status}`) });
          for (const socket of stalled.clients) socket.terminate();
          await new Promise<void>(resolve => stalled.close(() => resolve()));
        },
      };
    } };
  });
  realProcessIt.each(["one failure", "two failures", "automatic follow-up", "Retry after handoff", "next message", "person stops", "marker gone",
    "other run", "other session", "new generation", "restore committed", "second endpoint unavailable"])("the original session survives: %s", async fault => {
    starts = 0;
    failedLaunches.length = 0;
    const message = fault === "automatic follow-up" || fault === "Retry after handoff";
    failures = message || fault === "two failures" || fault === "next message" ? 2 : 1;
    stop = fault === "person stops";
    marker = ["marker gone", "other run", "other session", "new generation", "restore committed"].includes(fault) ? fault : "";
    const changed = !!marker && marker !== "restore committed";
    lostEndpoint = fault === "second endpoint unavailable";
    stopped = undefined;
    const t = await task("ingress", message ? "opening" : undefined);
    await stopped;
    const [f] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, t.crashed.id));
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, t.crashed.id));
    const calls = (await readFile(t.calls, "utf8")).trim().split("\n");
    expect.soft(failedLaunches).toEqual(Array(failures).fill({ connections: 0, commands: ["run.attach:pending"] }));
    expect.soft(events.some(e => e.eventType === "session.started")).toBe(false);
    expect.soft(events.some(e => e.payload?.span === "provider.session.continuity_break")).toBe(false);
    if (stop || failures === 2 || changed || lostEndpoint) {
      expect.soft(calls).toEqual(["thread/start:-"]);
      if (stop) {
        expect(stopped).toBeDefined();
        expect(t.crashed.status).toBe("cancelled");
        expect(starts).toBe(2);
        return;
      }
      if (marker === "new generation") {
        expect(starts).toBe(2);
        const path = join(t.root, t.first.nativeSessionId!, "control-plane", "control-plane-state.json");
        expect(JSON.parse(await readFile(path, "utf8")).schema).toBe("paperclip.runner.external-control-plane-state.v1");
        return;
      }
      const claims = await claimNativeSessionResumptions({ db: t.db, runnerInstanceId: "next-controller", runIds: [t.crashed.id],
        now: new Date((f!.nextAttemptAt ?? new Date()).getTime() + 1), deferIneligible: false });
      expect.soft(claims).toHaveLength(0);
      expect.soft(f).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
      expect.soft(await t.holds()).toMatchObject([{ status: "active", ownerType: failures === 2 ? "system" : "board" }]);
      expect(await t.status()).toBe("blocked");
      const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, t.agentId));
      expect(pointer?.sessionParamsJson?.sessionId).toBe(t.first.nativeSessionId);
      if (changed || lostEndpoint) {
        expect(starts).toBe(changed ? 2 : 3);
        return;
      }
      expect(starts).toBe(3);
      if (fault === "automatic follow-up") {
        const finished = t.crashed.finishedAt!.getTime();
        await settleUnrecoverableExecutions(t.db, new Date(finished + 1));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        expect(await t.runs()).toHaveLength(2);
        const [pending] = await t.holds();
        expect(pending).toMatchObject({ status: "active", ownerType: "system" });
        const retryAt = (pending!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt;
        expect(retryAt - finished).toBeGreaterThanOrEqual(30_000);
        expect(await t.cards()).toHaveLength(0);
        await settleUnrecoverableExecutions(t.db, new Date(retryAt + 1));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      } else if (fault === "next message") {
        const comment = await issueService(t.db).addComment(t.issueId, "Continue checking.", { userId: t.owner });
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: t.owner,
          payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment.id, source: "issue.comment",
            wakeReason: "issue_commented" } });
      } else {
        if (fault === "Retry after handoff") {
          const [waiting] = await t.holds();
          await settleUnrecoverableExecutions(t.db, new Date(waiting!.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS + 1));
          expect(await t.holds()).toMatchObject([{ status: "active", ownerType: "board" }]);
          expect((await t.cards()).length).toBeGreaterThan(0);
          expect(await t.runs()).toHaveLength(2);
        }
        const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
          actorSource: "local_implicit", observedRunId: t.crashed.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
      }
      const runs = await t.drain();
      expect(starts).toBe(4);
      expect(runs).toHaveLength(3);
      expect(runs[2]?.contextSnapshot?.forceFreshSession).not.toBe(true);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
      expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
      if (message) expect(await readFile(join(t.root, "deliveries"), "utf8")).toBe("0\n1\n");
      return;
    }
    expect(calls).toEqual(["thread/start:-", t.resume]);
    expect(t.crashed.status).toBe("succeeded");
    expect(t.crashed.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: t.checkpoint.providerSessionId });
    expect(events.some(e => e.eventType === "session.resumed")).toBe(true);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 90_000);

  realProcessIt("missing provider state still takes the ordinary replacement path", async () => {
    starts = failures = 0;
    stop = lostEndpoint = false;
    marker = "";
    const t = await task("missing");
    expect(t.crashed.status).toBe("succeeded");
    expect(await readFile(t.calls, "utf8")).toBe("thread/start:-\nthread/start:-\n");
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, t.crashed.id));
    expect(events.some(e => e.payload?.span === "provider.session.continuity_break")).toBe(true);
  }, 90_000);
});
