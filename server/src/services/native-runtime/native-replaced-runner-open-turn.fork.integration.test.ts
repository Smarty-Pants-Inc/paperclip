import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../heartbeat.js";

const provider = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/test/fixtures/fake-late-accounting-codex-app-server.mjs");
const quote = (part: string) => `'${part.replaceAll("'", "'\\''")}'`;

// Real heartbeat, runnerd, PRP and native finalization. The provider command is the process boundary: it sends usage
// reports after its first turn completed, so the Runner ends itself before it writes that turn's end down, and its
// replacement stands ready with the turn open and no provider.
describeEmbeddedPostgres("a native run whose replaced Runner left its turn open", () => {
  const fixture = nativeRestartFixture();

  /** `turnQuietMs`: how long the controller waits before it ends the open turn by itself. */
  async function openTurn(turnQuietMs: number) {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "result.json"), state = join(root, "provider.json");
    await mkdir(root);
    await writeFile(proxy, `#!/bin/sh\nexec ${[process.execPath, provider, state, "result", report].map(quote).join(" ")}\n`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const diagnostics: string[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ reportedWorkDisposition: "done", summary: "March checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          runnerBinary: defaultCapabilityRunnerdBinary(), codexArgs: [],
          runnerReconnectGraceMs: 10_000, replacedRunnerTurnQuietMs: turnQuietMs, onDiagnostic: message => { diagnostics.push(message); },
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
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    const coordinator = async (runId: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0] ?? null;
    await wake();
    await heartbeat.resumeQueuedRuns();
    await waitForCondition("the replacement Runner to stand ready", () => diagnostics.includes("runner process restored its durable PRP session"), 30_000);
    const [run] = await runs();
    return {
      db, heartbeat, issueId, runId: run!.id, runs, coordinator, diagnostics,
      provider: async () => JSON.parse(await readFile(state, "utf8")) as { processes: number; resumed: string[]; turns: Record<string, string> },
      /** The execution gave its ownership of the run back. */
      released: (runId: string) => waitForCondition("the execution to give its ownership back", async () => {
        const owner = await coordinator(runId);
        return owner !== null && owner.leaseOwner === null;
      }, 20_000),
      async nextMessage() {
        await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
        await wake();
        await heartbeat.resumeQueuedRuns();
        await waitForCondition("the next run to end", async () => {
          const next = (await runs()).at(-1)!;
          return next.id !== run!.id && !["queued", "running"].includes(next.status);
        }, 40_000);
        await heartbeat.drainActiveRunExecutions();
        return (await runs()).at(-1)!;
      },
      async close() {
        for (const bundle of transports) {
          await bundle.transport.close().catch(() => undefined);
          const { runnerPid, providerPid } = bundle.evidence();
          for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
        }
      },
    };
  }

  realProcessIt("ends the run as succeeded and continues its conversation with the next message", async () => {
    const t = await openTurn(300);
    try {
      await t.released(t.runId);
      await waitForCondition("the run to end", async () => (await t.runs())[0]!.status !== "running", 20_000);
      expect((await t.runs())[0]).toMatchObject({ id: t.runId, status: "succeeded" });
      expect(await t.coordinator(t.runId)).toMatchObject({ phase: "committed" });
      expect(await t.provider()).toMatchObject({ processes: 1, turns: { "late-turn-1": "completed" } });
      const next = await t.nextMessage();
      expect(next).toMatchObject({ status: "succeeded", nativeSessionId: (await t.runs())[0]!.nativeSessionId });
      expect(await t.provider()).toMatchObject({ resumed: ["late-accounting-thread"], turns: { "late-turn-1": "completed", "late-turn-2": "completed" } });
    } finally { await t.close(); }
  }, 120_000);
});
