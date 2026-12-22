// test-budget:allow-standalone-db: the restart fixture owns the Runner, the controller and the session database.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, documentRevisions, heartbeatRuns, issueDocuments, issues,
  issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { documentService } from "../documents.js";
import { heartbeatService } from "../heartbeat.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";

const PLAN = "1. Read the March report.\n2. List the gaps.";
const MODEL = "example/model";

// Real heartbeat, runnerd, PRP and settle. The provider command is the process boundary: a proxy that gives the fake
// app server's answers the shape of the Pi driver's, and counts the turns that reach the provider.
describeEmbeddedPostgres("a Plan-mode task on a native Pi agent", () => {
  const fixture = nativeRestartFixture();

  type Report = { artifacts?: { kind: string; ref: string }[]; reportedWorkDisposition: string };

  /** One Plan task run to its end. `saved`: the agent saves the plan with its document tool, then reports. */
  async function planRun(input: { title: string; report: Report; saved?: boolean }) {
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
    if (request.method === 'thread/start') {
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
      adapterConfig: { provider: "pi_rpc", model: MODEL, lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: input.title, status: "in_progress", priority: "medium",
      workMode: "planning", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const answers: string[] = [];
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding, contract = execution.completionContract.contract;
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const result = { schema: "paperclip.run_result.v1" as const,
          summary: "The plan is ready.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
            criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], attentionRequests: [], artifacts: [], ...input.report };
        if (input.saved) {
          await documentService(db).upsertIssueDocument({ issueId, key: "plan", title: "Plan", format: "markdown", body: PLAN,
            baseRevisionId: undefined, createdByAgentId: agentId, createdByRunId: runId });
          answers.push(await nativeCompletionFeedback(db, runId, result as unknown as PrpStructuredRunResult));
        }
        await writeFile(report, JSON.stringify(result));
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
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options) };
    } });
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    } finally { for (const bundle of transports) await bundle.transport.close(); }

    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
    expect(runs.map(run => ({ status: run.status, error: run.error }))).toEqual([{ status: "succeeded", error: null }]);
    expect(runs[0]!.runnerProfileJson).toMatchObject({ nativeExecutionInput: { executionMode: "plan", provider: { kind: "pi_rpc" } } });
    expect(await readFile(turns, "utf8")).toBe("turn\n");
    const plans = await db.select({ body: documentRevisions.body }).from(issueDocuments)
      .innerJoin(documentRevisions, eq(documentRevisions.documentId, issueDocuments.documentId))
      .where(and(eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, "plan")));
    expect(plans).toEqual([{ body: PLAN }]);
    const cards = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    expect(cards.map(card => ({ kind: card.kind, status: card.status, label: (card.payload as { acceptLabel?: string }).acceptLabel })))
      .toEqual([{ kind: "request_confirmation", status: "pending", label: "Approve plan" }]);
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { answers, status: task!.status };
  }

  realProcessIt("runs its turn, saves the plan and asks for its review", async () => {
    // The final result carries the plan, the way a harness without a native plan mode can return one.
    await planRun({ title: "Plan April", report: { reportedWorkDisposition: "needs_review",
      artifacts: [{ kind: "native_provider_plan", ref: `<proposed_plan>\n${PLAN}\n</proposed_plan>` }] } });
  }, 120_000);

  for (const reportedWorkDisposition of ["done", "needs_review"]) {
    realProcessIt(`accepts ${reportedWorkDisposition} for a plan it saved with its document tool, though the file it plans isn't there yet`, async () => {
      const { answers, status } = await planRun({ title: "Create the file welcome.txt with one friendly line", saved: true, report: { reportedWorkDisposition } });
      expect(answers).toEqual([expect.stringContaining("Paperclip asks the user to approve it")]);
      expect(status).toBe("in_review");
    }, 120_000);
  }
});
