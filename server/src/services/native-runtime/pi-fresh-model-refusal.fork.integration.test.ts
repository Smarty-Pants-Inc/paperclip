import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companyMemberships, completionContracts, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend, createRunnerdCodexTransport, providerFailureFromError } from "../../vendor/paperclip-runner/index.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";

// Replay the Pi proxy's thread/start refusal at the process boundary. Runnerd,
// the session.open command, failure decoding and restart claims are real.
async function openingTranscript(root: string, transient: boolean) {
  const path = join(root, "pi-proxy");
  const message = transient ? "Provider temporarily unavailable" : "pi_startup_refused: pi_set_model_failed: Model not found: example/missing";
  const providerFailure = { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", message,
    category: "model_unavailable", retryability: transient ? "transient" : "requires_action" };
  await writeFile(path, `#!${process.execPath}
const { appendFileSync } = require('node:fs');
require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
  const { id, method } = JSON.parse(line);
  if (id == null) return;
  appendFileSync(${JSON.stringify(join(root, "calls"))}, method + '\\n');
  const frame = method === 'initialize' ? { result: { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } } }
    : { error: ${JSON.stringify({ code: -32000, message, data: { providerFailure } })} };
  process.stdout.write(JSON.stringify({ id, ...frame }) + '\\n');
});
`, { mode: 0o700 });
  return path;
}

describeEmbeddedPostgres("Pi model unavailable on a fresh session.open", () => {
  const environment = nativeRestartFixture();
  async function open(label: string, remote: boolean, chat: boolean, transient = false) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const fixture = await environment.seedRun(label);
    const { db, runId, issueId, native } = fixture;
    const userId = randomUUID(), model = "example/missing", cwd = join(runtimeRoot, runId);
    await mkdir(cwd);
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model } }).where(eq(agents.id, agentId));
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(issues).set({ responsibleUserId: userId, createdByUserId: userId,
      ...(chat && { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }) }).where(eq(issues.id, issueId));
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please respond." }).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model, ...(chat && { conversationMode: true as const }) },
      task: { identifier: issueId, title: label, description: null, prompt: "Please respond.", workMode: "standard" },
      workspace: { cwd, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, wakeCommentId: comment!.id, conversationSessionGeneration: 0 },
      runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    const runner = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, join(cwd, "session")),
      lifecyclePolicy: execution.session.lifecyclePolicy, provider: "pi_rpc", piProxyPath: await openingTranscript(cwd, transient), piRpcModel: model });
    const backend = createNativeSessionBackend(execution, { codexTransportFactory: () => runner.transport });
    try {
      const failure = await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
        backend, useRunnerd: true, conversationMode: chat, runnerExecutionTarget: remote
          ? { kind: "remote", transport: "sandbox", providerKey: "fixture", remoteCwd: cwd } : { kind: "local" } })
        .then(() => null, (error: unknown) => error);
      expect(await readFile(join(cwd, "calls"), "utf8")).toBe("initialize\nthread/start\n");
      const typed = { provider: "pi_rpc", category: "model_unavailable", phase: "startup", retryability: transient ? "transient" : "requires_action" };
      expect(providerFailureFromError(failure)).toMatchObject(typed);
      const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(row!.failureDetail?.providerFailure).toMatchObject(typed);
      return { db, runId, companyId, userId, row: row! };
    } finally {
      // A refused open leaves no provider session to suspend at teardown.
      await runner.transport.close().catch(error => expect(error).toMatchObject({ name: "NativeSessionCloseUnrecoverableError" }));
    }
  }

  for (const target of ["local", "remote"]) for (const kind of ["chat", "task"]) {
    realProcessIt(`a ${target} ${kind} needs a new model, not another automatic attempt`, async () => {
      const { row } = await open(`${target}-${kind}`, target === "remote", kind === "chat");
      expect(row).toMatchObject({ phase: "terminal_failure", failureCode: "native_provider_model_rejected", nextAttemptAt: null });
    }, 120_000);
  }

  for (const stop of [false, true]) realProcessIt(`a transient local refusal ${stop ? "obeys Stop" : "still retries"}`, async () => {
    const { db, runId, userId, companyId, row } = await open(`transient-${stop}`, false, true, true);
    expect(row).toMatchObject({ phase: "retryable_failure", nextAttemptAt: expect.any(Date) });
    if (stop) {
      const app = express();
      app.use(express.json(), (req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", agentRoutes(db, {}));
      app.use(errorHandler);
      await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
    }
    const claims = await claimNativeRestartRecoveries({ db, runIds: [runId], restartKind: "hard", now: new Date(row.nextAttemptAt!.getTime() + 1) });
    expect(claims).toHaveLength(stop ? 0 : 1);
  }, 120_000);
});
