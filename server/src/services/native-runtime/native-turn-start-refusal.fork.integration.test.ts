// test-budget:allow-standalone-db: the restart fixture owns the Runner, the controller and the session database.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";

const MODEL = "example/model";
const HOURS = 3;

// Real heartbeat, runnerd, PRP, settle and recovery passes. The provider command is the process boundary: a proxy that
// gives the fake app server's answers the shape of the Pi driver's and counts the turns that reach the provider.
// `claimsPlan`: the harness declares a plan mode its session then does not open in, so the turn's start is refused.
describeEmbeddedPostgres("a turn whose mode its session cannot run", () => {
  const fixture = nativeRestartFixture();

  async function planTask(adapterConfig: Record<string, unknown> = { provider: "pi_rpc", model: MODEL, lifecycleMode: "per_turn" }) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json"), turns = join(root, "turns");
    await mkdir(root);
    await writeFile(turns, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line), request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    if (request.method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (request.method === 'thread/start' || request.method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: request.params.cwd }, model: request.params.model };
    }
    if (request.method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/start') appendFileSync(${JSON.stringify(turns)}, 'turn\\n');
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Plan April", status: "in_progress", priority: "medium",
      workMode: "planning", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding, contract = execution.completionContract.contract;
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done.",
          completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
            criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], attentionRequests: [], artifacts: [] }));
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: MODEL,
            runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [],
            stateDirectory: join(root, execution.session.normalizedSessionId!), lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return {
        descriptor: async () => {
          const descriptor = await (await backend).descriptor();
          return { ...descriptor, capabilities: { ...descriptor.capabilities, collaborationModes: ["default", "plan"] } };
        },
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options),
      };
    } });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
    }
    /** Every pass that can start work by itself, `minutes` of stored time later. */
    async function later(minutes: number) {
      await advanceStoredTime(db, minutes * 60_000);
      resetBacklogContinuationPacingForTests(db);
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.reconcileStrandedAssignedIssues();
      await heartbeat.promoteDueScheduledRetries();
      await drain();
    }
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    await drain();
    const presentation = async () => taskInterruptionPresentation(db, (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!);
    return { db, heartbeat, companyId, issueId, owner, runs, drain, later, presentation, turns: () => readFile(turns, "utf8") };
  }

  /** The run's own row and its coordinator: one start, no resume, and the reason in plain words. */
  async function expectOneFinalAnswer(t: Awaited<ReturnType<typeof planTask>>) {
    const runs = await t.runs();
    expect(runs.map(run => [run.status, run.errorCode, run.error])).toEqual([["failed", "native_turn_start_refused",
      "This agent can't work in Plan mode. No agent work started, and nothing is tried again by itself. "
      + "Change the task's mode or choose another agent, then press Retry."]]);
    const events = await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runs[0]!.id));
    expect(events.filter(event => event.message === "run started")).toHaveLength(1);
    expect(await t.turns()).toBe("");
    expect(await t.presentation()).toMatchObject({ canRetry: true, nextRetryAt: null,
      failure: { code: "native_turn_start_refused", title: "This agent can't work in the task's mode" } });
    return runs[0]!;
  }

  realProcessIt("ends in one failed run with a plain reason; nothing runs again by itself, and a person's Retry in another mode works", async () => {
    const t = await planTask();
    for (let pass = 0; pass < HOURS * 6; pass += 1) await t.later(10);
    const refused = await expectOneFinalAnswer(t);
    const [coordinator] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, refused.id));
    expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_turn_start_refused", attempt: 1, nextAttemptAt: null });

    await t.db.update(issues).set({ workMode: "standard" }).where(eq(issues.id, t.issueId));
    const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "session", idempotencyKey: randomUUID(), observedRunId: refused.id });
    expect(receipt).toMatchObject({ accepted: true });
    await t.heartbeat.resumeTaskRetry(t.companyId, (receipt as { requestId: string }).requestId);
    await t.drain();
    expect((await t.runs()).map(run => [run.status, run.error])).toEqual([["failed", refused.error], ["succeeded", null]]);
    expect(await t.turns()).toBe("turn\n");
  }, 280_000);

  realProcessIt("a setup that refuses Plan mode before its session opens gives the same one answer", async () => {
    // Claude with the computer's own login (a preconfigured home) can't plan: the server refuses the run's input.
    const t = await planTask({ provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-5-6", homeMode: "preconfigured", acpxPermissionMode: "approve-all", lifecycleMode: "per_turn" });
    for (let pass = 0; pass < HOURS * 6; pass += 1) await t.later(10);
    await expectOneFinalAnswer(t);
  }, 280_000);
});
