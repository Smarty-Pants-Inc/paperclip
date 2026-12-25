// Play: a task goes on after a break. In which conversation?
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, asc, eq, inArray, ne } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
vi.hoisted(() => { Object.assign(process.env, { PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT: "true", CI_HOW: "limitcut+assigned,limit2cut+assigned,limit2+assigned,startfell,fail,hang", MOST: "8", STILL: "6" }); });
import { agents, agentWakeupRequests, environmentLeases, heartbeatRunEvents, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestTaskRetry } from "../task-retry.js";

describeEmbeddedPostgres("a circle", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); }, 180_000);
  const MOST = Number(process.env.MOST ?? 12);
  boxIt.each((process.env.CI_HOW ?? "fail,cut,dead").split(","))("%s", async asked => {
    const [how, first_start] = asked.split("+") as [string, string?];
    const log: string[] = [], began = Date.now();
    let ahead = 0;
    if (process.env.OFF !== "1") vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const shares = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true", joinsLater = Boolean(process.env.WORK) && shares;
    if (joinsLater) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    if (joinsLater) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t.provider.reopenRecordedFolder = true;
    let up = new Date(), onHalt = () => {};
    if (process.env.SILENT !== "1") {
      let asked: string | undefined;
      t.provider.files = () => asked && t.running.has(asked) ? "whole" : undefined;
      t.provider.upSince = () => up;
      const counted = new Set<unknown>();
      t.provider.before = async (method, id) => {
        if (method === "environmentInspectLease") asked = id;
        const box = t.boxes.get(id ?? "") as { halt: () => unknown } | undefined;
        if (!box || counted.has(box)) return;
        counted.add(box);
        const halt = box.halt;
        box.halt = () => { up = new Date(); onHalt(); return halt(); };
      };
    }
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    const elsewhere = ["gone", "goneheard", "killed"].includes(how), other = elsewhere ? await t.otherServer({ sameDisk: true, ...(process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? { sharesWork: true } : {}) }) : null;
    const wakeup = (other?.wakeup ?? t.heartbeat.wakeup) as typeof t.heartbeat.wakeup;
    if (other) await wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    const [good] = how === "only" ? [] : other ? await t.runs() : await t.wake();
    if (how !== "only") expect(good!.status, good!.error ?? "first turn").toBe("succeeded");
    if (how !== "only") await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));

    let stopWork: (() => Promise<unknown>) | undefined;
    const startWork = async () => {
      const { startSharedServerWork } = await import("../../__tests__/helpers/shared-server-work.fork.js"), { deploymentNotifications } = await import("../deployment-notifications.js"), { createDeliveryWorkCoordinator } = await import("../delivery-work-coordinator.js");
      const url = fixture.current.temporary.connectionString, signals = deploymentNotifications(t.db, createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), { directDatabaseUrl: url });
      await signals.ready();
      const stop = await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, url, process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true");
      stopWork = async () => { await stop(); await signals.stop(); };
    };
    if (process.env.WORK === "early") await startWork();
    let deaf = false;
    const seenTurns = () => { try { return readFileSync(join(t.controller, "..", "model", "model.jsonl"), "utf8").split("\n").filter(line => line.includes('"event":"turn"')).length; } catch { return 0; } };
    const breaks = how === "two" ? [2, 3] : how === "only" ? [1] : [], stoppedAt = new Set<number>();
    if (breaks.length) {
      t.provider.cutOff = () => breaks.includes(seenTurns()) && !stoppedAt.has(seenTurns());
      onHalt = () => { stoppedAt.add(seenTurns()); };
      await t.refuseNextTurn("after work");
    }
    const turns = async () => (await t.turns()).length;
    if (["fail", "gone"].includes(how)) { t.provider.cutOff = () => deaf; await t.refuseNextTurn("after work"); }
    if (how === "hang" || how === "plain") await t.refuseNextTurn("after work");
    if (how.startsWith("limit")) await t.limitNextTurn();
    if (how === "pi") await t.endlessNextTurn();
    if (how === "cut") { await t.cutNextTurn(); t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/"); }
    if (how === "dead" || how === "killed") await t.endlessNextTurn();
    if (how === "goneheard") { t.provider.refuse = ({ direction }) => direction === "out"; await t.refuseNextTurn("after work"); }
    if (how === "startfell") {
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      let bad = true, orders = 0;
      const manager = t.pluginWorkerManager as unknown as { call: (...all: any[]) => Promise<unknown> }, call = manager.call;
      manager.call = async (plugin, method, params, ...rest) => {
        if (bad && method === "environmentExecute" && JSON.stringify(params).includes("runner-state") && ++orders)
          throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
        return call(plugin, method, params, ...rest);
      };
      void t.say("Check April too.").catch(error => log.push(`say ${String(error).slice(0, 200)}`));
      await expect.poll(async () => { void t.heartbeat.resumeQueuedRuns(); return (await t.runs())[1]?.status ?? "none"; }, { timeout: 150_000, interval: 50 }).toMatch(/failed|cancelled|interrupted|succeeded/);
      bad = false;
      log.push(`orders that were not confirmed: ${orders}`);
    } else if (how === "gonebox") {
      await t.endlessNextTurn();
      void t.say("Check April too.").catch(() => undefined);
      await expect.poll(async () => { void t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 90_000, interval: 20 }).toBe(2);
      const old = new Set([...t.boxes.keys()]);
      t.provider.outage = true;
      for (const box of t.boxes.values()) { box.halt(); box.cut(); }
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 180_000, interval: 100 }).not.toBe("running");
      await t.say("Please go on.").catch(() => undefined);
      t.provider.outage = false;
      let fell = false;
      const watch = setInterval(() => { void t.runs().then(all => { if (["failed", "cancelled"].includes(all[2]?.status ?? "")) fell = true; }).catch(() => undefined); }, 100);
      setTimeout(() => clearInterval(watch), 400_000).unref();
      t.provider.resume = (id: string) => !fell ? "refused" : old.has(id) ? "expired" : undefined;
      t.provider.refuseAcquire = true;
      const free = setInterval(() => { if (fell) { t.provider.refuseAcquire = false; clearInterval(free); } }, 50);
      setTimeout(() => clearInterval(free), 400_000).unref();
    } else {
    void wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", requestedByActorType: "system", requestedByActorId: null,
      payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation" } } as never).catch(error => log.push(`wake ${String(error).slice(0, 200)}`));
    await expect.poll(async () => { if (!other) void t.heartbeat.resumeQueuedRuns(); return turns(); }, { timeout: 90_000, interval: 20 }).toBe(how === "only" ? 1 : 2);
    deaf = true;
    if (how === "two") await t.refuseNextTurn("after work");
    if (how === "hang") {
      const failedTurns = async () => { const own = (await t.runs()).map(run => run.id); return (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(inArray(heartbeatRunEvents.runId, own), eq(heartbeatRunEvents.eventType, "turn.failed")))).length; };
      await expect.poll(failedTurns, { timeout: 90_000, interval: 5 }).toBeGreaterThan(0);
      log.push(`Runners that stand still: ${[...t.boxes.values()].map(box => box.signalRunners("SIGSTOP")).join(",")}`);
    }
    if (how === "dead") for (const box of t.boxes.values()) box.crashRunner();
    if (how === "pi") t.crashPi();
    const end = async () => { const ended = new Promise(resolve => other!.child.once("exit", resolve)); other!.child.kill("SIGKILL"); await ended; };
    if (how === "killed") await end();
    else await expect.poll(async () => (await t.runs())[how === "only" ? 0 : 1]!.status, { timeout: 150_000, interval: 20 }).not.toBe("running");
    if (elsewhere && how.startsWith("gone")) await end();
    }
    const early = (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `${lease.heartbeatRunId?.slice(0, 4)} ${lease.status}/${lease.cleanupStatus ?? "-"}/${hasRemoteTerminationReceipt(lease)}`);
    log.push(`leases as the turn had failed: ${early.join(" ")}`);
    deaf = false;
    t.provider.refuse = () => false;

    if (first_start?.startsWith("fallen") || first_start === "box") {
      let fell = !first_start.startsWith("fallen");
      const broken = (await t.runs()).length;
      const watch = setInterval(() => { void t.runs().then(all => { if (all.length > broken && ["failed", "cancelled"].includes(all[broken]!.status)) fell = true; }).catch(() => undefined); }, 100);
      setTimeout(() => clearInterval(watch), 400_000).unref();
      const gone = new Set([...t.boxes.keys()]);
      t.provider.resume = (id: string) => !fell ? "refused" : first_start.endsWith("box") && gone.has(id) ? "expired" : undefined;
    }
    if (process.env.WORK === "1") await startWork();
    if (first_start === "status") await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed", requestedByActorType: "system", requestedByActorId: null,
      payload: { issueId: t.issueId, mutation: "update" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_status_changed", source: "native_status_decision" } } as never).catch(error => { log.push(`status wake ${String(error).slice(0, 200)}`); });
    if (first_start === "message") await t.say("Check April too.").catch(error => { log.push(`message ${String(error).slice(0, 200)}`); });
    if (first_start === "retry") {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      log.push(`retry ${JSON.stringify(retry).slice(0, 200)}`);
      if (retry.accepted) await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    }
    if (how.startsWith("limit") && how !== "limit") {
      await expect.poll(async () => (await t.runs()).length, { timeout: 60_000 }).toBe(3);
      if (how !== "limitcut") await t.limitNextTurn();
      if (how !== "limit2") await t.cutNextTurn();
    }
    const first = (await t.runs())[0];
    const told = new Set<string>();
    const tell = async () => { for (const run of await t.runs()) {
      const key = `${run.id} ${run.status}`;
      if (told.has(key) || ["queued", "running"].includes(run.status)) continue;
      told.add(key);
      log.push(`+${Math.round((Date.now() - began) / 1000)}s/${Math.round(ahead / 60_000)}min run ${run.id.slice(0, 4)} ${run.status} ${run.errorCode ?? "-"} "${(run.error ?? "").replace(/\s+/g, " ").slice(0, 190)}" conversation=${run.nativeSessionId?.slice(0, 6)} wake=${run.contextSnapshot?.wakeReason} source=${run.contextSnapshot?.source} fresh=${run.contextSnapshot?.forceFreshSession ?? "-"}`);
    } };
    const tries: string[] = [];
    const quietly = async (name: string, what: () => Promise<unknown>) => { try { await what(); } catch (error) { const line = `${name}: ${String((error as Error)?.message ?? error).slice(0, 160)}`; if (!tries.includes(line)) tries.push(line); } };
    const scope = { companyId: t.companyId, issueId: t.issueId };
    const most = { runs: MOST, still: Number(process.env.STILL ?? 48) };
    const goRound = async () => {
    let idle = 0, still = 0, count = 0;
    for (const until = Date.now() + 540_000; Date.now() < until;) {
      await quietly("reap", () => t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }));
      await quietly("sweep", () => t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }));
      await quietly("settle", () => settleUnrecoverableExecutions(t.db, new Date()));
      await quietly("deliver", () => deliverReconciledExecutions(t.db, t.heartbeat.wakeup));
      await quietly("promote", () => t.heartbeat.promoteDueScheduledRetries(new Date()));
      if (first_start === "assigned") await quietly("assigned", () => t.heartbeat.checkAssignedWorkInvariant(scope));
      if (first_start !== "assigned") await quietly("stranded", () => t.heartbeat.reconcileStrandedAssignedIssues(scope));
      if (first_start !== "assigned") await quietly("assigned", () => t.heartbeat.checkAssignedWorkInvariant(scope));
      await quietly("drain", () => t.drain());
      await tell();
      const runs = await t.runs();
      if (runs.length > (how === "only" ? 1 : ["two", "limitcut", "limit2", "limit2cut"].includes(how) ? 3 : 2) && runs.at(-1)!.status === "succeeded" || runs.length >= most.runs) break;
      if (runs.length !== count) { count = runs.length; idle = still = 0; continue; }
      await new Promise(resolve => setTimeout(resolve, stopWork ? 2_500 : 400));
      if (++idle % 3 === 0) { if (++still > most.still) break; ahead += 10 * 60_000; await quietly("time", () => advanceStoredTime(t.db, 10 * 60_000)); }
    }
    };
    await goRound();
    if (process.env.AFTER === "retry" && (await t.runs()).at(-1)!.status !== "succeeded") {
      const before = (await t.runs()).length, retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      log.push(`-- the server has stopped after ${before} runs; now the person presses Retry: ${JSON.stringify(retry).slice(0, 200)}`);
      if (retry.accepted) await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
      most.runs = before + 7; most.still = 12;
      await goRound();
    }
    if (process.env.AFTER === "message" && (await t.runs()).at(-1)!.status !== "succeeded") {
      log.push(`-- the server has stopped after ${(await t.runs()).length} runs; now the person writes`);
      await t.say("Please go on.").catch(error => { log.push(`message ${String(error).slice(0, 200)}`); });
      most.runs = (await t.runs()).length + 7;
      most.still = 12;
      await goRound();
      log.push(`-- "Please go on." reached the model ${await t.heard("Please go on.")} times`);
    }
    await stopWork?.();
    const runs = await t.runs(), last = runs.at(-1)!, refused = runs.filter(run => /warm_recovery_refused=owner_unsettled/.test(run.error ?? "")).length;
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    for (const hold of await t.holds()) log.push(`hold ${hold.cause} ${hold.status}/${hold.outcome} owner=${hold.ownerType} delivery=${hold.evidence.continuationDelivery ?? "-"} kept=${(hold.evidence.freshContinuation as { session?: string } | undefined)?.session ?? "-"} next="${String(hold.nextAction).slice(0, 170)}"`);
    for (const wake of await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), ne(agentWakeupRequests.status, "completed")))) log.push(`wake ${wake.reason} ${wake.status} ${String(wake.error ?? "").slice(0, 120)}`);
    for (const line of await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))) log.push(`line ${line.authorType} "${String(line.body).slice(0, 200)}"`);
    for (const row of await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId))) log.push(`end ${row.runId.slice(0, 4)} ${row.phase} result=${row.resultId ? "yes" : "no"} failure=${row.failureCode ?? "-"}`);
    for (const lease of await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)).orderBy(asc(environmentLeases.createdAt))) log.push(`lease of ${lease.heartbeatRunId?.slice(0, 4)} box=${lease.providerLeaseId?.slice(0, 4)} ${lease.status} cleanup=${lease.cleanupStatus ?? "-"} policy=${lease.leasePolicy} receipt=${hasRemoteTerminationReceipt(lease)} failure=${lease.failureReason ?? "-"}`);
    log.push(`provider calls ${t.cleanup.map(call => call.method.replace("environment", "")).join(",") || "none"}`);
    const { attentionService } = await import("../attention.js"), { taskInterruptionPresentation } = await import("../task-interruption-presentation.js");
    const feed = await attentionService(t.db).list(t.companyId, { userId: t.owner, view: "all" });
    for (const item of feed.items.filter(item => item.subject.id === t.issueId || (item.subject.metadata as { sourceIssueId?: string } | undefined)?.sourceIssueId === t.issueId)) log.push(`card ${JSON.stringify(item).slice(0, 700)}`);
    log.push(`page ${JSON.stringify(await taskInterruptionPresentation(t.db, task as never)).slice(0, 700)}`);
    log.push(`task's own word ${JSON.stringify(task!.unblockDescriptor)}`);
    log.push(`passes that threw: ${tries.join(" | ") || "none"}`);
    const verdict = runs.length >= MOST && last.status !== "succeeded" ? "CIRCLE" : last.status !== "succeeded" ? "STOPPED" : last.nativeSessionId === first!.nativeSessionId ? "SAME" : "NEW CONVERSATION";
    console.log(`RESULT ${verdict} | ${asked} | saves-after-every-turn=${process.env.OFF !== "1"} files=${process.env.SILENT === "1" ? "silent" : "whole"} work=${process.env.WORK ?? "none"} shared=${process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true"} runs=${runs.length} owner_unsettled=${refused} simulated=${Math.round(ahead / 60_000)}min task=${task!.status} knew=${(await t.turns()).map(turn => turn.before)}\n${log.map(line => `LOG ${line}`).join("\n")}`);
    expect(verdict).toBe("SAME");
  }, 1_300_000);
});
