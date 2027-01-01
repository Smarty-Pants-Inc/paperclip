import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, companySecrets, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { aiConnectionService } from "../ai-connections.js";
import { secretService } from "../secrets.js";
import { executionWorkspaceService } from "../execution-workspaces.js";
import { acceptSteeredIdentity, prepareSteeredIdentity } from "../run-identity.js";

const SCHEMA_VERSION = 1;

// Real heartbeat, runnerd, PRP and session preparation on an organization AI key. The provider command is the process
// boundary: a proxy around the fake app server. Each run is woken the way a person's message wakes it, and the thread shows
// the "New session" line the run's start wrote. The test reads that line from the thread, as the product stores it.
describeEmbeddedPostgres("the New session line names why a run started a new conversation", () => {
  const fixture = nativeRestartFixture();

  async function task() {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), nextPerson = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json");
    await mkdir(root);
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
// The fake app server's ids start "provider-". A managed AI home registers that word for masking, and provider input
// refuses an id holding a registered value: rename it on the way out and back.
createInterface({input:child.stdout}).on('line', line => process.stdout.write(line.split('provider-').join('prv1-')+'\\n'));
createInterface({input:process.stdin}).on('line', line => child.stdin.write(line.split('prv1-').join('provider-')+'\\n'));
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    for (const [id, name] of [[owner, "Owner"], [nextPerson, "Next"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${name.toLowerCase()}-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active",
        membershipRole: id === owner ? "owner" : "member" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const shared = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...shared } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    // The fake app server makes no Paperclip MCP call, so a trigger writes the row the native read path writes before a read
    // as the person (person_scoped_reads, first source `get_task_context`): the first run, and only it, reads as its person.
    const name = `new_session_person_read_${issueId.replaceAll("-", "")}`;
    await db.execute(sql.raw(`
      create or replace function ${name}() returns trigger language plpgsql as $$ begin
        insert into person_scoped_reads (company_id, run_id, first_source)
          select new.company_id, new.run_id, 'get_task_context' where not exists (select 1 from person_scoped_reads read
            join heartbeat_runs run on run.id = read.run_id where run.agent_id = new.agent_id)
          on conflict do nothing;
        return new; end $$;
      create trigger ${name} after insert on heartbeat_run_events for each row
        when (new.event_type = 'turn.started' and new.company_id = '${companyId}' and new.agent_id = '${agentId}') execute function ${name}();`));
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
        const bundle = createRunnerdCodexTransport({ codexCommand: proxy, runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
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
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close().catch(() => undefined);
      return runs();
    }
    /** The task is handed to this person, and a wake runs for them. */
    async function wakeFor(person: string) {
      await db.update(issues).set({ responsibleUserId: person, status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    /** The thread's "New session" line for a run, as the thread stores it. */
    async function line(runId: string) {
      const rows = await db.select({ body: issueComments.body, metadata: issueComments.metadata }).from(issueComments)
        .where(and(eq(issueComments.issueId, issueId), sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
          sql`${issueComments.metadata}->>'sourceRunId' = ${runId}`));
      return rows.map(row => ({ body: row.body, sections: row.metadata?.sections ?? null }));
    }
    /** The AI account's key is replaced by hand: the same account, a new credential generation. */
    async function replaceKey() {
      const [secret] = await db.select({ id: companySecrets.id }).from(companySecrets).where(and(eq(companySecrets.companyId, companyId),
        eq(companySecrets.name, `ai-${shared.grantId}`)));
      await secretService(db).rotate(secret!.id, { value: "fixture-replaced" }, { userId: owner });
    }
    /** A person picks the task's own folder as its workspace: it applies at the task's next run. */
    async function selectWorkspace() {
      const [row] = await db.select({ revision: issues.workspaceBindingRevision }).from(issues).where(eq(issues.id, issueId));
      await executionWorkspaceService(db).selectTaskWorkspace({ companyId, issueId, selection: { kind: "task_directory" },
        actor: { type: "board", source: "local_implicit", isInstanceAdmin: true }, expectedBindingRevision: row!.revision, requestKey: randomUUID() });
    }
    /**
     * The other person's comment is steered into a run of the task and accepted, with the product's own identity functions. The
     * run is a finished one here, so it is running again only while the steer is written.
     */
    async function steerInto(runId: string, person: string) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, body: "One more thing.", authorUserId: person }).returning();
      await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, runId));
      await db.transaction(async tx => {
        const pending = await prepareSteeredIdentity(tx as never, { companyId, runId, messageId: comment!.id, issueId });
        await acceptSteeredIdentity(tx as never, pending);
      });
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
    }
    return { db, companyId, agentId, issueId, owner, nextPerson, drain, runs, wakeFor, line, replaceKey, selectWorkspace, steerInto };
  }

  /** The Reason rows of the line's Conversation section, as the thread shows them. */
  const reasons = (lines: { sections: unknown }[]) => (lines[0]?.sections as { rows: { type: string; value?: string }[] }[] | null ?? [])
    .flatMap(section => section.rows).filter(row => row.type === "key_value").map(row => row.value);

  realProcessIt("a person's run after another person's names the person change as the reason", async () => {
    const t = await task();
    const first = (await t.wakeFor(t.owner)).at(-1)!;
    expect(first).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    const next = (await t.wakeFor(t.nextPerson)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.nextPerson });
    // The conversation did not continue: its saved identity is the first person's.
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    const lines = await t.line(next.id);
    expect(lines).toHaveLength(1);
    expect(reasons(lines)).toEqual(["this run acts for a different person than the saved conversation"]);
    // The line names no person.
    expect(JSON.stringify(lines)).not.toContain(t.owner);
    expect(JSON.stringify(lines)).not.toContain(t.nextPerson);
  }, 180_000);

  realProcessIt("the same person's run after the AI account's key was replaced names the credential change as the reason", async () => {
    const t = await task();
    await t.wakeFor(t.owner);
    await t.replaceKey();
    const next = (await t.wakeFor(t.owner)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    expect((next.resultJson as { configFreshness: { session: Record<string, unknown> } }).configFreshness.session)
      .toMatchObject({ reset: true, taskSessionReused: false, credentialIdentityResetRunId: next.id });
    const lines = await t.line(next.id);
    expect(lines).toHaveLength(1);
    expect(reasons(lines)).toEqual(["the AI account's credential changed"]);
  }, 180_000);

  realProcessIt("the first person's next run after another person's message was steered into the conversation names that as the reason", async () => {
    const t = await task();
    // The first person's run saves the conversation (and, as in the first-run tests, reads as that person). Another person steers a
    // comment into it, and it is accepted.
    const first = (await t.wakeFor(t.owner)).at(-1)!;
    expect(first).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    await t.steerInto(first.id, t.nextPerson);
    // The first person's next run has the saved identity, yet the conversation is not offered to it.
    const next = (await t.wakeFor(t.owner)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    // The fingerprint matches; only the conversation's own record refuses it.
    expect((next.resultJson as { configFreshness: { session: Record<string, unknown> } }).configFreshness.session)
      .toMatchObject({ reset: false, credentialIdentityResetRunId: next.id });
    const lines = await t.line(next.id);
    expect(lines).toHaveLength(1);
    expect(reasons(lines)).toEqual(["the saved conversation also ran for a different person"]);
  }, 180_000);

  realProcessIt("a run that starts over because the task's workspace selection changed keeps that reason", async () => {
    const t = await task();
    await t.wakeFor(t.owner);
    await t.selectWorkspace();
    const next = (await t.wakeFor(t.owner)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: t.owner });
    expect((next.resultJson as { configFreshness: { session: Record<string, unknown> } }).configFreshness.session)
      .toMatchObject({ reset: true, taskSessionReused: false, credentialIdentityResetRunId: null,
        resetReasons: ["the task workspace selection changed"] });
    const lines = await t.line(next.id);
    expect(lines).toHaveLength(1);
    expect(reasons(lines)).toEqual(["the task workspace selection changed"]);
  }, 180_000);
});
