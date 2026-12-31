// test-budget:allow-standalone-db: real Runner, authenticated Stop, persisted run and follow-up message.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { heartbeatService } from "../heartbeat.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { boardAuthService } from "../board-auth.js";

const provider = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/test/fixtures/refused-stop.fork.mjs");

// A refused interrupt is not the same as silence. An explicit run cancellation still
// owns cleanup, even when the provider will never send the end of that turn.
describeEmbeddedPostgres("the Runner answers Stop with a refusal", () => {
  const fixture = nativeRestartFixture();

  realProcessIt.each(["per_turn", "warm"] as const)("releases the run and reads the next message in the same conversation (%s)", async lifecycle => {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "result.json"), state = join(root, "provider.json");
    await mkdir(root);
    const trace = (runId: string) => join(root, runId + ".trace");
    await writeFile(proxy, `#!/bin/sh\nexec ${[process.execPath, provider, state, report].map(arg => `'${arg.replaceAll("'", "'\\''")}'`).join(" ")}\n`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: lifecycle }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ reportedWorkDisposition: "done", summary: "Checked the request.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          environment: { PAPERCLIP_PROVIDER_TRACE_PATH: trace(runId) },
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
        recoverSession: async (session, recovery) => (await backend).recoverSession!(session, recovery),
      };
    } });
    const wake = () => heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    /** A person's message on the task, with the wake the comment route gives the assignee. */
    async function message(body: string) {
      const [written] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: written!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId: written!.id, wakeCommentId: written!.id, source: "issue.comment",
          wakeReason: "issue_commented" } });
    }
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    const key = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: owner, name: "Test owner" });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    try {
      await wake();
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [first] = await runs();
      expect(first).toMatchObject({ status: "succeeded" });
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await message("Check April too.");
      await heartbeat.resumeQueuedRuns();
      const stopped = (await runs())[1]!;
      const events = async () => (await db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
        .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, stopped.id))).filter(event => event.payload?.prpEvent);
      await waitForCondition("the second turn's message", async () => JSON.stringify(await events()).includes("Reading April."), 30_000);

      const response = await request(app).post(`/api/heartbeat-runs/${stopped.id}/cancel`)
        .set("Authorization", `Bearer ${key.token}`).send({});
      expect(response.status).toBe(200);
      expect((await runs())[1]!.status).toBe("cancelled");
      // Don't wait for cleanup to finish before the person writes again.
      await message("Only April, please.");
      const ownerOfStoppedRun = async () => (await db.select().from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, stopped.id)))[0]!;
      await waitForCondition("the cancelled execution to release its lease",
        async () => (await ownerOfStoppedRun()).leaseOwner === null, 20_000);
      expect(await ownerOfStoppedRun()).toMatchObject({ leaseOwner: null, leaseExpiresAt: null });

      // Read the original provider frames back from disk, not a transport callback.
      const frames = (await readFile(trace(stopped.id), "utf8")).trim().split("\n").map(line => JSON.parse(line))
        .filter(entry => entry.kind === "frame").map(entry => JSON.parse(Buffer.from(entry.rawBase64, "base64").toString()));
      const interrupts = frames.filter(frame => frame.method === "turn/interrupt");
      expect(interrupts.length).toBeGreaterThanOrEqual(2);
      for (const call of interrupts) expect(frames.some(reply => reply.id === call.id && reply.error?.code === -32601)).toBe(true);
      expect(frames.some(frame => frame.method === "item/completed" && frame.params.item.text === "Reading April.")).toBe(true);
      expect((await heartbeat.readLog(stopped.id)).content).toContain("Reading April.");
      expect((await events()).map(event => event.type).filter(type => /^turn\.(completed|failed|interrupted|cancelled)$/.test(type))).toEqual([]);

      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const history = await runs();
      expect(history.map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
      expect(first!.nativeSessionId).toBeTruthy();
      expect(history[2]!.nativeSessionId).toBe(first!.nativeSessionId);
      expect(history[2]!.resultJson?.summary).toBe("Checked the request.");
      const providerState = JSON.parse(await readFile(state, "utf8"));
      console.info(lifecycle, "interrupts in raw trace:", interrupts.length, "runs:", history.map(run => run.status),
        "follow-up in turn inputs:", providerState.heard);
      expect(providerState).toMatchObject({
        heard: [false, false, true],
        resumed: ["april-thread", "april-thread"],
        turns: { "turn-1": "completed", "turn-2": "interrupted", "turn-3": "completed" },
      });
    } finally {
      for (const bundle of transports) await bundle.transport.close().catch(() => undefined);
    }
  }, 120_000);
});
