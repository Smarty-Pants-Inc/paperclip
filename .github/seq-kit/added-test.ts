// Looks on and writes down, judges nothing. The last answer is in no save, its sandbox does not wake, and one start finds no new one.
// Then there are sandboxes again. Minute by minute the server does its regular work. Runs on build 17b's tree and on build 18's.
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, environmentLeases, issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

describeEmbeddedPostgres("no sandbox for a while", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each([["4 minutes of outage, nobody writes", true], ["12 minutes of outage, nobody writes", true], ["12 minutes of outage, she writes in it", true], ["12 minutes of outage, nobody writes", false]] as const)("looks on: %s, last turn saved: %s", async (how, saved) => {
    (warmRetirementSaveWait as any).delaysMs = [100];
    const wait = (await import("../reusable-sandbox-resume-replacement.js").catch(() => ({})) as any).onlyCopyWait;
    if (wait) Object.assign(wait, { ms: 3_000, everyMs: 1_000 });
    (resetBacklogContinuationPacingForTests as any)();
    const t = await refusingSandboxTask(fixture) as any;
    const count = async (words: string) => { const n = await t.heard(words); return Array.isArray(n) ? n.length : n; };
    const say = async (words: string) => { await t.say(words); await t.drain(); };
    let releases = "";
    const look = async (when: string) => {
      const runs = await t.runs(), opens = await t.opens(), names: Record<string, number> = {};
      runs.forEach((run: any, n: number) => { names[run.id] = n + 1; });
      const short = (value: any): any => typeof value === "string" ? (names[value] ? `run ${names[value]}` : /^[0-9a-f-]{36}$/.test(value) ? value.slice(-6) : value.slice(0, 90))
        : Array.isArray(value) ? value.map(short) : value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([name, inner]) => [name, short(inner)])) : value;
      const pick = ["reusableSandboxKeptAfterReplacement", "sandboxLeaseAcquisition", "replaceBeforeReuse", "remoteExecutionTermination", "savedConversationLost"];
      const leases = (await t.db.select().from(environmentLeases)).filter((row: any) => names[row.heartbeatRunId]).sort((x: any, y: any) => +x.createdAt - +y.createdAt)
        .map((row: any) => ({ box: short(row.providerLeaseId), run: names[row.heartbeatRunId], status: row.status, failure: row.failureReason,
          ...Object.fromEntries(pick.filter(name => row.metadata?.[name] !== undefined).map(name => [name, short(row.metadata[name])])) }));
      const saves = (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map((row: any) => `run ${names[row.runId]} ${row.status}`);
      const actions = (await t.holds()).map((row: any) => ({ cause: row.cause, status: row.status, outcome: row.outcome, system: row.evidence?.systemRecovery?.state, resumeAt: row.resumeAt }));
      const wakes = (await t.db.select().from(agentWakeupRequests)).sort((x: any, y: any) => +x.requestedAt - +y.requestedAt).slice(-5).map((row: any) => `${row.reason} ${row.status} ${String(row.error ?? "").slice(0, 90)}`);
      const told = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map((row: any) => `${row.authorType}: ${String(row.body).slice(0, 130)}`);
      const heard: Record<string, number> = {};
      for (const words of ["Please go on.", "And May?", "And June?"]) heard[words] = await count(words);
      console.log("LOOK " + JSON.stringify({ how, saved, when, runs: runs.map((run: any) => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession ?? "-"} ${run.contextSnapshot?.wakeReason ?? ""}`), heard, starts: opens.filter((open: any) => open.event === "start").length, told: told.slice(-3) }));
      console.log("ROWS " + JSON.stringify({ how, saved, when, leases, saves, actions, wakes, errors: runs.map((run: any) => String(run.error ?? "").slice(0, 170)), releases }));
    };
    /** One minute goes by, and the server does its regular work. */
    const minute = async () => {
      await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await (reconcileRetainedWorkspaces as any)(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.resumeQueuedRuns();
      await t.drain();
    };
    const minutes = async (words: string, most: number) => { let passed = 0; while (passed < most && !await count(words)) { await minute(); passed++; } return passed; };
    try {
      await say("Check March.");
      const current = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter((row: any) => row.status === "current").map((row: any) => row.runId);
      await expect.poll(current, { timeout: 15_000 }).toEqual([(await t.runs())[0].id]);
      const [box] = [...t.boxes.keys()];
      let refused = 0, noNew = false;
      if (!saved) t.provider.refuse = ({ providerLeaseId, direction, to }: any) => providerLeaseId === box && direction === "out" && String(to).includes("/failover-backups/") && ++refused > 0;
      await say("Check April too.");
      if (saved) await expect.poll(current, { timeout: 15_000 }).toEqual([(await t.runs())[1].id]);
      else await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      t.provider.resume = () => "refused";
      t.provider.stopsAtRelease = true;
      const real = t.pluginWorkerManager.call;
      t.pluginWorkerManager.call = async (...args: any[]) => {
        if (args[1] === "environmentAcquireLease" && noNew) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "create refused" });
        const answer = await real(...args);
        if (args[1] === "environmentReleaseLease") releases += answer ? "said " : "silent ";
        return answer;
      };
      noNew = true;
      // The outage: no wake comes through and nobody gets a new sandbox. The server does its regular work all the time.
      const length = Number.parseInt(how, 10);
      await say("Please go on."); await look("the first start in the outage");
      for (let passed = 0; passed < length; passed++) { if (how.includes("she writes in it") && passed === 6) await say("And May?"); await minute(); }
      await look(`after ${length} minutes of outage`);
      noNew = false; t.provider.resume = undefined;
      await look(`minutes by itself: ${await minutes("Please go on.", 65)}`);
      if (!how.includes("she writes in it")) await say("And May?"); await look("And May?"); await look(`minutes after And May?: ${await minutes("And May?", 65)}`);
      await say("And June?"); await look("she writes And June?"); await look(`minutes after And June?: ${await minutes("And June?", 65)}`);
    } finally { await t.close(); }
  }, 1_500_000);
});
