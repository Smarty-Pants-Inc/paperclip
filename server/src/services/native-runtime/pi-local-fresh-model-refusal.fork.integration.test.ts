import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

// The installed provider pack is the real Pi driver boundary: runnerd launches
// dist/cli/pi-rpc-command.sh, which launches the vendored Pi runtime. The
// selected model is absent from Pi's catalog, so Pi itself refuses set_model
// during thread/start and the proxy reports its typed startup refusal
// (model_unavailable, requires_action). Where no pack is installed, that case
// is skipped; the one with a stand-in for Pi, which gives the refusal the
// installed Pi gave, runs wherever the Runner program is.
const providerPackRoot = process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH?.trim()
  || "/opt/paperclip-runner/provider-pack";
const runnerBinary = process.env.PAPERCLIP_RUNNER_REMOTE_BINARY_PATH?.trim()
  || (existsSync(defaultCapabilityRunnerdBinary())
    ? defaultCapabilityRunnerdBinary()
    : "/opt/paperclip-runner/bin/paperclip-runnerd");
const piProxyPath = join(providerPackRoot, "dist/cli/pi-rpc-command.sh");
const piResourcesDirectory = join(providerPackRoot, "pi-resources");
const realPiHarnessAvailable = process.platform === "linux"
  && existsSync(runnerBinary)
  && existsSync(piProxyPath)
  && existsSync(piResourcesDirectory)
  && existsSync(join(providerPackRoot, "node_modules/node/bin/node"))
  && existsSync(join(providerPackRoot, "pi-runtime/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js"));
const realPiIt = realPiHarnessAvailable ? it : it.skip;
/** What the installed Pi says. */
const refusedMessage = "pi_startup_refused: pi_set_model_failed: Model not found: openai/missing-model; model set 'openai/missing-model', routed as 'openai/missing-model'";

// A fresh local Pi session whose provider refuses the selected model at
// thread/start: the runnerd command result carries the typed startup refusal
// (model_unavailable, requires_action) exactly as Pi reports it. It cannot
// succeed on retry with the same model, so the run ends at once with the model
// refusal and waits for a person to choose a model.
describeEmbeddedPostgres("Pi model refused at the start of a local fresh session", () => {
  const fixture = nativeRestartFixture();

  async function refuseFreshStart(label: string, standIn = false) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const model = "openai/missing-model";
    const root = join(runtimeRoot, `pi-fresh-${label}`);
    const stateDirectory = join(root, "session");
    const home = join(root, "home");
    await mkdir(home, { recursive: true });
    const proxy = join(root, "pi-stand-in");
    if (standIn) await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
child.stdout.pipe(process.stdout);
require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
  const { id, method } = JSON.parse(line);
  if (method !== 'thread/start') return child.stdin.write(line + '\\n');
  process.stdout.write(JSON.stringify({ id, error: { code: -32603, message: 'set_model failed', data: { providerFailure: {
    schema: 'paperclip.provider-failure.v1', provider: 'pi_rpc', phase: 'startup', category: 'model_unavailable', retryability: 'requires_action',
    message: ${JSON.stringify(refusedMessage)} } } } }) + '\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi fresh worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model, lifecycleMode: "per_turn" },
      runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Start Pi fresh session", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const contract = execution.completionContract.contract;
        await writeFile(join(root, "reply.json"), JSON.stringify({ schema: "paperclip.run_result.v1",
          reportedWorkDisposition: "done", summary: "Model check finished.",
          completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
            criteria: contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
            remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const bundle = createRunnerdCodexTransport({
            provider: "pi_rpc", piRpcModel: model,
            ...(standIn ? { piProxyPath: proxy, codexCommand: fakeCodexAppServer, codexArgs: [], runnerBinary: defaultCapabilityRunnerdBinary() }
              : { piProxyPath, piResourcesDirectory, runnerBinary }), stateDirectory: join(stateDirectory, execution.session.normalizedSessionId!),
            environment: { HOME: home, PATH: process.env.PATH },
            lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
            providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
          });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return {
        descriptor: async () => (await backend).descriptor(),
        openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options),
      };
    } });
    let evidence: ReturnType<ReturnType<typeof createRunnerdCodexTransport>["evidence"]> | null = null;
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    } finally {
      for (const bundle of transports.splice(0)) {
        evidence ??= bundle.evidence();
        await bundle.transport.close().catch(() => undefined);
      }
    }
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
    const run = runs[0]!;
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const holds = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId)));
    const presentation = await taskInterruptionPresentation(db, issue!);
    const sessionFiles = await readdir(join(root, "session"), { recursive: true }).catch(() => []);
    return { db, run, runs, coordinator, issue: issue!, holds, presentation, sessionFiles, evidence };
  }

  realProcessIt("ends the run once with a stand-in for Pi, no retry, and the person's model refusal", () => expectEndedOnce("STANDIN", true), 120_000);
  realPiIt("ends the run once with the installed Pi, no retry, and the person's model refusal", () => expectEndedOnce("MODEL", false), 120_000);

  async function expectEndedOnce(label: string, standIn: boolean) {
    const { run, runs, coordinator, issue, holds, presentation, sessionFiles, evidence } = await refuseFreshStart(label, standIn);
    const retryRows = runs
      .filter(row => row.retryOfRunId !== null || row.scheduledRetryReason !== null || row.scheduledRetryAttempt !== 0)
      .map(row => ({ scheduledRetryReason: row.scheduledRetryReason, scheduledRetryAttempt: row.scheduledRetryAttempt,
        retryOfRunId: row.retryOfRunId }));
    const history = (coordinator?.recoveryHistory ?? []) as Array<{ disposition?: string }>;
    expect({
      retryRows,
      historyDispositions: history.map(entry => entry.disposition),
      run: { status: run.status, errorCode: run.errorCode, retryOfRunId: run.retryOfRunId,
        scheduledRetryReason: run.scheduledRetryReason, scheduledRetryAttempt: run.scheduledRetryAttempt },
      coordinator: { phase: coordinator?.phase, failureCode: coordinator?.failureCode,
        nextAttemptAt: coordinator?.nextAttemptAt },
      issue: { status: issue.status },
      holds: holds.map(hold => ({ kind: hold.kind, status: hold.status, ownerType: hold.ownerType, cause: hold.cause })),
    }).toMatchObject({
      retryRows: [],
      historyDispositions: ["terminal_failure"],
      run: { status: "failed", errorCode: "native_provider_model_rejected", retryOfRunId: null,
        scheduledRetryReason: null, scheduledRetryAttempt: 0 },
      coordinator: { phase: "terminal_failure", failureCode: "native_provider_model_rejected", nextAttemptAt: null },
      issue: { status: "blocked" },
      holds: [expect.objectContaining({ kind: "active_run_watchdog", status: "active", ownerType: "board",
        cause: "native_provider_model_rejected" })],
    });
    expect(run.resultJson).toMatchObject({ providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc",
      phase: "startup", category: "model_unavailable", retryability: "requires_action",
      message: refusedMessage } });
    expect(presentation).toMatchObject({ state: "waiting_for_user", userAction: "choose_model",
      rejectedModel: "openai/missing-model",
      providerFailure: { category: "model_unavailable", retryability: "requires_action",
        message: refusedMessage } });
    // With the installed Pi the exact routed model message above comes from its own set_model
    // error; the real runnerd process handled the provider launch and refusal,
    // and the real Pi proxy created the per-session Pi home under the state
    // directory before the provider process exited.
    expect(evidence).toMatchObject({ runnerPid: expect.any(Number), runnerExited: true });
    if (!standIn) expect(sessionFiles.filter(file => file.endsWith("pi-home/agent/settings.json"))).not.toHaveLength(0);
  }
});
