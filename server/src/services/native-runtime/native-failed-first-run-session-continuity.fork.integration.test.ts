import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { aiConnectionService } from "../ai-connections.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";

const SCHEMA_VERSION = 1;

// Real heartbeat, runnerd, PRP, native finalization, status decision and run completion. The provider command is the
// process boundary: a proxy around the fake app server (in Pi's protocol, or Codex's for an organization AI key) that can
// fail the first turn (`fail`: the turn ends failed after its result was accepted) or kill the provider before the turn
// ends (`crash`), and that answers every later resume with `resumeFault`. Triggers record the task session at the moments
// the product reads it, and stand in for a person's Reset Sessions or a newer run's row, committed with the executor's
// release of the task.
describeEmbeddedPostgres("failed first native run session continuity", () => {
  const fixture = nativeRestartFixture();

  /**
   * `organizationGrant`: a Codex agent runs on an organization OpenAI key (a Pi agent cannot use one). `readAsPerson`: the task's first
   * run, and only it, reads as its person when its turn starts. The fake app server makes no Paperclip MCP call, so a trigger writes the row the native read path
   * writes before such a read (recordPersonScopedRead: person_scoped_reads, first source `get_task_context`).
   */
  async function firstRun(firstTurn: "fail" | "crash" | "stale", resumeFault: "ok" | "exit" = "ok",
    organizationGrant?: { readAsPerson: boolean }) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), mode = join(root, "mode"), resumeMode = join(root, "resume-mode");
    await mkdir(root);
    await writeFile(calls, "");
    await writeFile(mode, firstTurn);
    await writeFile(resumeMode, resumeFault);
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync, writeFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
const firstTurn = () => readFileSync(${JSON.stringify(mode)}, 'utf8');
// The fake app server's ids start "provider-". A managed AI home registers that word for masking, and provider input
// refuses an id holding a registered value: rename it on the way out and back.
const rename = ${JSON.stringify(Boolean(organizationGrant))};
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(rename ? line.split('provider-').join('prv1-') : line);
  if (frame.method === 'turn/completed' && firstTurn() === 'crash') {
    appendFileSync(${JSON.stringify(calls)}, 'crash\\n');
    child.stdin.end(); process.exit(1);
  }
  if (frame.method === 'turn/completed' && firstTurn() === 'fail') {
    frame.params.turn.status = 'failed';
    writeFileSync(${JSON.stringify(mode)}, 'ok');
    appendFileSync(${JSON.stringify(calls)}, 'fail\\n');
  }
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request && ${JSON.stringify(!organizationGrant)}) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: params.cwd }, model: params.model };
    }
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/start' && firstTurn() === 'stale') {
    // The Pi driver refuses the session's history: the driver's own typed refusal.
    writeFileSync(${JSON.stringify(mode)}, 'ok');
    const message = 'pi_history_checkpoint_stale: session ' + params.threadId + ' history is behind its checkpoint';
    const providerFailure = { schema: 'paperclip.provider-failure.v' + ${SCHEMA_VERSION}, provider: 'pi_rpc', phase: 'turn', category: 'unknown',
      retryability: 'unknown', message, providerCode: 'pi_history_checkpoint_stale' };
    process.stdout.write(JSON.stringify({ id, error: { code: -32000, message, data: { providerFailure } } })+'\\n');
    return;
  }
  if (method === 'thread/start' || method === 'thread/resume') {
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
    if (method === 'thread/resume' && readFileSync(${JSON.stringify(resumeMode)}, 'utf8') === 'exit') { child.stdin.end(); process.exit(1); }
  }
  child.stdin.write((rename ? line.split('prv1-').join('provider-') : line)+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    // A person's email is masked in provider input: it must not hold the person's id, which provider input carries.
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    const model = organizationGrant ? "test-model" : "example/model";
    const nextPerson = randomUUID();
    let aiConnection: Record<string, unknown> | undefined;
    if (organizationGrant) {
      await db.insert(authUsers).values({ id: nextPerson, name: "Next", email: `next-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: nextPerson, principalType: "user", status: "active", membershipRole: "member" });
      const shared = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
        name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
      aiConnection = { provider: "openai", method: "api_key", mode: "shared", ...shared };
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: organizationGrant ? "codex" : "pi_rpc", model, lifecycleMode: "per_turn" },
      runtimeConfig: aiConnection ? { aiConnection } : {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    // The task session as the status decision and the task's release found it.
    await db.execute(sql.raw(`
      create table if not exists first_run_pointer_probe (seq bigserial primary key, issue_id uuid, moment text, session_id text, fingerprint boolean,
        audience jsonb, params jsonb);
      create or replace function first_run_pointer_probe_record(issue uuid, moment text) returns void language sql as $$
        insert into first_run_pointer_probe(issue_id, moment, session_id, fingerprint, audience, params)
        select issue, moment, (select session_params_json->>'sessionId' from agent_task_sessions where task_key = issue::text),
          coalesce((select session_params_json ? '__paperclipConfigFingerprint' from agent_task_sessions where task_key = issue::text), false),
          (select session_params_json->'paperclipSharedAudience' from agent_task_sessions where task_key = issue::text),
          (select session_params_json from agent_task_sessions where task_key = issue::text) $$;
      create or replace function first_run_pointer_probe_decision() returns trigger language plpgsql as $$ begin
        perform first_run_pointer_probe_record(new.issue_id, 'decision:' || new.reason_code); return new; end $$;
      drop trigger if exists first_run_pointer_probe_decision on status_decisions;
      create trigger first_run_pointer_probe_decision after insert on status_decisions for each row execute function first_run_pointer_probe_decision();
      create or replace function first_run_pointer_probe_release() returns trigger language plpgsql as $$ begin
        perform first_run_pointer_probe_record(new.id, 'release'); return new; end $$;
      drop trigger if exists first_run_pointer_probe_release on issues;
      create trigger first_run_pointer_probe_release after update of execution_run_id on issues for each row
        when (old.execution_run_id is not null and new.execution_run_id is null) execute function first_run_pointer_probe_release();`));
    if (organizationGrant?.readAsPerson) {
      const name = `first_run_person_read_${issueId.replaceAll("-", "")}`;
      await db.execute(sql.raw(`
        create or replace function ${name}() returns trigger language plpgsql as $$ begin
          insert into person_scoped_reads (company_id, run_id, first_source)
            select new.company_id, new.run_id, 'get_task_context' where not exists (select 1 from person_scoped_reads read
              join heartbeat_runs run on run.id = read.run_id where run.agent_id = new.agent_id)
            on conflict do nothing;
          return new; end $$;
        create trigger ${name} after insert on heartbeat_run_events for each row
          when (new.event_type = 'turn.started' and new.company_id = '${companyId}' and new.agent_id = '${agentId}') execute function ${name}();`));
    }
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: `paperclip.run_result.v${SCHEMA_VERSION}`, reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ ...(organizationGrant ? { codexCommand: proxy } : { provider: "pi_rpc" as const,
          piProxyPath: proxy, piRpcModel: model, codexCommand: fakeCodexAppServer }),
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          stateDirectory: join(root, execution.session.normalizedSessionId!),
          lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
          providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
            normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      } });
    }
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const backend = driver(execution);
      return {
        descriptor: async () => (await backend).descriptor(),
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options),
      };
    } });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    async function drain(delivery?: "status" | "worker") {
      try {
        if (delivery === "worker") {
          // No manual dispatch on this path. The controller must deliver the retry exactly once.
          expect(process.env.HEARTBEAT_SCHEDULER_ENABLED).not.toBe("false");
          const errors: unknown[] = [];
          const worker = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
          try {
            await heartbeat.registerQueuedRunDispatchWork(worker, () => true).ready;
            await heartbeat.registerDeferredReceiptWork(worker, () => true).ready;
            await waitForCondition("the status worker's retry", async () => (await runs())[1]?.status === "succeeded", 60_000);
          } finally {
            await worker.stop();
          }
          expect(errors).toEqual([]);
        } else {
          await heartbeat.resumeQueuedRuns();
          if (delivery === "status") {
            await heartbeat.drainActiveRunExecutions();
            await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
          }
        }
        await heartbeat.drainActiveRunExecutions();
        return await runs();
      } finally {
        // A provider killed mid-turn leaves a transport that cannot suspend; the run already failed on it.
        for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      }
    }
    const pointer = async () => (await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.taskKey, issueId))))[0] ?? null;
    const probes = async () => [...await db.execute<{ moment: string; session_id: string | null; fingerprint: boolean;
      audience: Record<string, unknown> | null; params: Record<string, unknown> | null }>(
      sql`select moment, session_id, fingerprint, audience, params from first_run_pointer_probe where issue_id = ${issueId} order by seq`)];
    const coordinator = async (runId: string) => (await db.select().from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId)))[0] ?? null;
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    /** The task is handed to the other person, and that person's wake runs on the same organization key. */
    async function wakeAsNextPerson() {
      await db.update(issues).set({ responsibleUserId: nextPerson, status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    /** The provider's behaviour from now on: its next turn, and each resume. */
    async function faults(turn: "ok" | "crash", resume: "ok" | "exit") {
      await writeFile(mode, turn);
      await writeFile(resumeMode, resume);
    }
    return { db, heartbeat, companyId, agentId, issueId, owner, nextPerson, drain, runs, pointer, probes, coordinator, wakeAsNextPerson, faults,

      opens: async () => (await readFile(calls, "utf8")).trim().split("\n") };
  }

  type FirstRun = Awaited<ReturnType<typeof firstRun>>;

  /** Run the interrupted first run's timed resumes until its executor ends it (each resume dies with the provider). */
  async function exhaustResumes(t: FirstRun, runId: string) {
    for (let attempt = 0; attempt < 4 && (await t.coordinator(runId))?.phase !== "terminal_failure"; attempt += 1) {
      await advanceStoredTime(t.db, 31_000);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.drain();
    }
    expect(await t.coordinator(runId)).toMatchObject({ phase: "terminal_failure", failureCode: "native_session_retry_exhausted" });
  }

  /** As if this happened in the commit in which the native executor ends the run and releases its task. */
  async function atTerminalRelease(t: FirstRun, statement: string) {
    const name = `first_run_at_release_${t.issueId.replaceAll("-", "")}`;
    await t.db.execute(sql.raw(`
      create or replace function ${name}() returns trigger language plpgsql as $$ begin ${statement}; return new; end $$;
      create trigger ${name} after update of phase on native_run_finalizations for each row
        when (new.issue_id = '${t.issueId}' and new.phase = 'terminal_failure' and old.phase is distinct from new.phase)
        execute function ${name}();`));
  }

  realProcessIt("a native status retry continues the session of a first run whose accepted result failed", async () => {
    const t = await firstRun("fail");
    const holds = () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    expect(await holds()).toEqual([]);
    const completed = await t.drain("worker");
    // Check history, not just active rows: even a transient escalation is wrong.
    expect(await holds()).toEqual([]);
    expect(completed).toHaveLength(2);
    const [first, retry] = completed;
    expect(first).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
    expect(await t.coordinator(first!.id)).toMatchObject({ phase: "committed" });
    // The status decision keeps the work and schedules the task's retry from the failed run's own commit. A retry
    // may be admitted from that moment, long before the failed run's completion saves anything.
    const decided = (await t.probes()).find(probe => probe.moment === "decision:run_failed_partial_evidence_preserved");
    expect(decided).toMatchObject({ moment: "decision:run_failed_partial_evidence_preserved", session_id: first!.nativeSessionId,
      fingerprint: true });
    expect((await t.probes()).find(probe => probe.moment === "release")).toMatchObject({ session_id: first!.nativeSessionId });
    expect(first!.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published", runId: first!.id });
    expect(retry!.contextSnapshot).toMatchObject({ wakeReason: "issue_status_changed" });
    expect(retry!.contextSnapshot).toHaveProperty("nativeStatusRetry");
    expect(retry).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect(retry!.resultJson?.configFreshness).toMatchObject({ session: { reset: false, taskSessionReused: true } });
    expect(await t.opens()).toEqual(["thread/start:-", "fail", "thread/resume:codex-thread-1"]);
  }, 120_000);

  realProcessIt("one board action remains due when the scheduled retry is cancelled before admission", async () => {
    const t = await firstRun("fail");
    const scope = { companyId: t.companyId, issueId: t.issueId };
    const holds = () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    const initial = await t.drain();
    expect(initial).toMatchObject([{ status: "failed" }]);
    await t.heartbeat.reconcileStrandedAssignedIssues(scope);
    expect(await holds()).toEqual([]);
    // A terminal dispatch refusal after release, not a person's Stop or an
    // explicit replacement. No later run takes over the failed turn's work.
    const cancelled = await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(
      eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "queued"), eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
      sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusRetry,sourceRunId}' = ${initial[0]!.id}`,
    )).returning({ id: agentWakeupRequests.id });
    expect(cancelled).toHaveLength(1);
    await t.heartbeat.reconcileStrandedAssignedIssues(scope);
    await t.heartbeat.reconcileStrandedAssignedIssues(scope);
    expect(await t.runs()).toHaveLength(1);
    expect(await holds()).toMatchObject([{ kind: "stranded_assigned_issue", status: "active", ownerType: "board",
      evidence: { latestRunId: initial[0]!.id } }]);
  }, 120_000);

  realProcessIt.each([true, false])("the status worker settles only its own earlier stranded action (same source: %s)", async sameSource => {
    const t = await firstRun("fail");
    // Stop between release and worker admission, as on upgrade from a writer
    // that raised a board action before the scheduled retry was consumed.
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    const initial = await t.runs();
    expect(initial).toMatchObject([{ status: "failed" }]);
    const first = initial[0]!;
    const holds = () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    expect(await holds()).toEqual([]);
    const latestRunId = sameSource ? first.id : randomUUID();
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId,
      kind: "stranded_assigned_issue", cause: "stranded_assigned_issue", ownerType: "board", status: "active",
      previousOwnerAgentId: t.agentId, returnOwnerAgentId: t.agentId, fingerprint: `stranded:${latestRunId}`,
      evidence: { latestRunId }, nextAction: "Review the failed turn" });
    expect(await t.drain("worker")).toMatchObject([{ id: first.id, status: "failed" },
      { status: "succeeded", nativeSessionId: first.nativeSessionId }]);
    expect(await holds()).toMatchObject([sameSource ? { status: "resolved", outcome: "restored" } : { status: "active" }]);
  }, 120_000);

  realProcessIt("a first run that the executor ends after its resumes are used up saves its own session", async () => {
    const t = await firstRun("crash", "exit");
    const [first] = await t.drain();
    expect(first).toMatchObject({ status: "failed" });
    await exhaustResumes(t, first!.id);
    expect(await t.pointer()).toMatchObject({ lastRunId: first!.id, sessionParamsJson: expect.objectContaining({
      sessionId: first!.nativeSessionId, __paperclipConfigFingerprint: expect.any(String) }) });
  }, 120_000);

  realProcessIt("after a first turn that used up its resumes the page warns that Retry may have to leave the task's folder, and the run's line says that it did", async () => {
    const t = await firstRun("crash", "exit");
    const [first] = await t.drain();
    await exhaustResumes(t, first!.id);
    await t.faults("ok", "ok");
    const [task] = await t.db.select().from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    const shown = await taskInterruptionPresentation(t.db, task!);
    expect(shown, JSON.stringify(shown)).toMatchObject({ state: "failed", canRetry: true, retryConversation: {
      message: "Retry may start a new conversation: the task may have to go on in another folder. Your messages stay here. In a new conversation the agent gets the first and latest messages again, but not everything it did before." } });
    const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "local_implicit", observedRunId: first!.id, idempotencyKey: randomUUID() });
    await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
    const retried = (await t.drain()).at(-1)!;
    expect(retried).toMatchObject({ status: "succeeded", contextSnapshot: { wakeReason: "task_retry" },
      runnerProfileJson: { sessionContinuity: { reason: "the task now works in another folder", previousNativeSessionId: first!.nativeSessionId } } });
    expect(retried.nativeSessionId).not.toBe(first!.nativeSessionId);
  }, 120_000);

  realProcessIt("failure completion does not recreate a task session reset after the executor released the task", async () => {
    const t = await firstRun("crash", "exit");
    const [first] = await t.drain();
    await atTerminalRelease(t, `delete from agent_task_sessions where task_key = '${t.issueId}'`);
    await exhaustResumes(t, first!.id);
    expect(await t.pointer()).toBeNull();
  }, 120_000);

  realProcessIt("failure completion does not replace a newer run's task session", async () => {
    const t = await firstRun("crash", "exit");
    const [first] = await t.drain();
    const newer = `newer-runner:${randomUUID()}`;
    await atTerminalRelease(t, `update agent_task_sessions set goal_source_id = '${newer}',
      session_params_json = '{"sessionId": "newer-session"}'::jsonb where task_key = '${t.issueId}'`);
    await exhaustResumes(t, first!.id);
    expect(await t.pointer()).toMatchObject({ goalSourceId: newer, lastRunId: null, sessionParamsJson: { sessionId: "newer-session" } });
  }, 120_000);

  realProcessIt("a first run whose session history the Pi driver refuses saves no session", async () => {
    // Nothing asked this run to keep its session (no requireSameSession), and it checkpointed the session it opened.
    const t = await firstRun("stale");
    const [first] = await t.drain();
    expect(first).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
    expect((first!.runnerProfileJson?.sessionCheckpoint as { identity?: { runId?: string } } | undefined)?.identity?.runId).toBe(first!.id);
    expect(await t.coordinator(first!.id)).toMatchObject({ phase: "terminal_failure", failureCode: "native_checkpoint_resume_refused" });
    expect((await t.runs())[0]!.contextSnapshot?.requireSameSession).toBeUndefined();
    expect((await t.pointer())?.sessionParamsJson?.sessionId ?? null).toBeNull();
  }, 120_000);

  realProcessIt.each([false, true])(
    "on an organization AI key, a failed first run publishes its conversation's audience record (read as its person: %s)", async readAsPerson => {
      const t = await firstRun("fail", "ok", { readAsPerson });
      const [first, retry] = await t.drain("status");
      expect(first).toMatchObject({ status: "failed", errorCode: "adapter_failed", responsibleUserId: t.owner });
      // When the status decision schedules the retry, the row names the session with who it was for, and whether it read as them.
      expect((await t.probes()).find(probe => probe.moment === "decision:run_failed_partial_evidence_preserved")).toMatchObject({
        session_id: first!.nativeSessionId, fingerprint: true,
        audience: { runId: first!.id, persons: [t.owner], historyKnown: true, personScopedReads: readAsPerson } });
      // The task's own status retry, for the same person, continues the conversation.
      expect(retry).toMatchObject({ status: "succeeded", responsibleUserId: t.owner, nativeSessionId: first!.nativeSessionId });
      expect(retry!.contextSnapshot).toHaveProperty("nativeStatusRetry");
      expect(await t.opens()).toEqual(["thread/start:-", "fail", "thread/resume:codex-thread-1"]);
    }, 120_000);

  realProcessIt.each([
    ["continues", false],
    ["starts a fresh conversation instead of continuing", true],
  ] as const)("on an organization AI key, another person's next run %s a failed first run's conversation (read as its person: %s)",
    async (_outcome, readAsPerson) => {
      const t = await firstRun("fail", "ok", { readAsPerson });
      const [first] = await t.drain("status");
      const runs = await t.wakeAsNextPerson();
      const next = runs.at(-1)!;
      // That run is the other person's, through the product's own wake, claim and session preparation.
      expect(runs).toHaveLength(3);
      expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.nextPerson });
      if (readAsPerson) {
        expect(next.nativeSessionId).not.toBe(first!.nativeSessionId);
        expect((await t.opens()).at(-1)).toBe("thread/start:-");
      } else {
        expect(next.nativeSessionId).toBe(first!.nativeSessionId);
        expect((await t.opens()).at(-1)).toBe("thread/resume:codex-thread-1");
      }
    }, 120_000);

  // Failure completion's own save (run-completion.ts failRun): the first run's provider dies after its turn and every resume dies
  // too, so the executor ends the run and nothing saves the session before it. The task then waits on the board (a plain wake
  // is refused), and another person continues it with Retry. A Retry after the resumes were used up starts a fresh provider
  // thread whoever asks; whether that run may continue the saved conversation is still decided on the row failure completion
  // saved, by its audience record.
  realProcessIt.each([
    ["may continue", false],
    ["may not continue", true],
  ] as const)("on an organization AI key, another person's Retry %s the conversation failure completion saved after a first run's resumes were used up (read as its person: %s)",
    async (_outcome, readAsPerson) => {
      const t = await firstRun("crash", "exit", { readAsPerson });
      const [first] = await t.drain();
      expect(first).toMatchObject({ status: "failed", responsibleUserId: t.owner });
      await exhaustResumes(t, first!.id);
      expect(await t.pointer()).toMatchObject({ lastRunId: first!.id, sessionParamsJson: expect.objectContaining({
        sessionId: first!.nativeSessionId, paperclipSharedAudience: expect.objectContaining({ runId: first!.id, persons: [t.owner],
          historyKnown: true, personScopedReads: readAsPerson }) }) });
      // The task is handed to the other person, who presses Retry: the product's own request (POST /issues/:id/retry) and admission.
      await t.faults("ok", "ok");
      await t.db.update(issues).set({ responsibleUserId: t.nextPerson, status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const [task] = await t.db.select().from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
      const shown = await taskInterruptionPresentation(t.db, task!, t.nextPerson);
      expect(shown?.retryConversation?.message).toMatch(/^Retry may start a new conversation/);
      const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.nextPerson,
        actorSource: "session", idempotencyKey: randomUUID(), observedRunId: first!.id });
      expect(receipt).toMatchObject({ accepted: true });
      await t.heartbeat.resumeTaskRetry(t.companyId, (receipt as { requestId: string }).requestId);
      const runs = await t.drain();
      const next = runs.at(-1)!;
      expect(runs).toHaveLength(2);
      expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.nextPerson });
      expect(next.contextSnapshot).toMatchObject({ wakeReason: "task_retry" });
      const session = (next.resultJson as { configFreshness: { session: Record<string, unknown> } }).configFreshness.session;
      expect(session.resetReasons).toContain("forceFreshSession was requested");
      expect((await t.opens()).at(-1)).toBe("thread/start:-");
      // The saved row is offered to the other person's run; its audience record refuses it only after a read as the first person.
      expect(session).toMatchObject({ taskSessionAvailable: true, storedFingerprintPresent: true,
        credentialIdentityResetRunId: readAsPerson ? next.id : null });
    }, 180_000);
});
