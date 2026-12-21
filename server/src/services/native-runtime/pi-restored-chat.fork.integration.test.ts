// A person's own chat through HTTP, embedded PostgreSQL and runnerd. The Pi command
// is the external boundary. This is a session-selection proof, not a Boat restore rig.
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { selectPiRestore } from "./pi-selected-restore.fork.js";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentTaskSessions, authUsers, createDb, heartbeatRuns, heartbeatRunEvents, environmentLeases, environments } from "@paperclipai/db";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { routeApp, seedCompanyWithBoardAccess } from "../../__tests__/helpers/route-test-harness.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { heartbeatService } from "../heartbeat.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

const execute: CommandManagedRuntimeRunner["execute"] = request => new Promise((resolve, reject) => {
  const child = spawn(request.command, request.args ?? []);
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; });
  child.stderr.on("data", data => { stderr += data; });
  child.on("error", reject);
  child.on("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut: false, pid: child.pid ?? null, startedAt: null }));
  child.stdin.end(request.stdin);
});

describeEmbeddedPostgres("a selected Pi chat on a replacement Runner", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each(["settled", "live", "retirement unproven"])("a replacement after a failed close: %s", async scenario => {
    const { temporary, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, randomUUID());
    await mkdir(root);
    const db = createDb(temporary.connectionString);
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Owner's chat");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const model = "example/model";
    const [agent] = await db.insert(agents).values({ companyId, name: "Chat agent", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model, lifecycleMode: "per_turn" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true } }, permissions: {} }).returning();
    const agentId = agent!.id;
    const api = request(routeApp(db, actor, issueRoutes, agentRoutes));
    const { body: chat } = await api.post(`/api/companies/${companyId}/chats/${agentId}`).send({}).expect(200);
    const issueId: string = chat.id;
    const calls = join(root, "opens"), reply = join(root, "reply.json"), proxy = join(root, "pi-proxy");
    const environmentId = randomUUID(), oldBox = `bx_${randomUUID()}`, newBox = `bx_${randomUUID()}`;
    await db.insert(environments).values({ id: environmentId, name: `Isolated ${environmentId}`, driver: "sandbox" });
    await db.execute(sql`insert into pi_history_restore_allowlist(company_id, environment_id, agent_id, note)
      values (${companyId}, ${environmentId}, ${agentId}, 'test')`);
    // Only the process boundary knows the store verdict. The proxy returns a new ID unless the server
    // staged a selection and the requested transcript is settled. It never reads a prior work directory.
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync, readFileSync, existsSync, writeFileSync, mkdirSync } = require('node:fs');
const { createInterface } = require('node:readline');
const normalized = process.env.PAPERCLIP_NORMALIZED_SESSION_ID;
const runtime = process.env.PAPERCLIP_PI_RUNTIME_DIR;
const path = runtime + '/pi-restore-' + process.env.PAPERCLIP_RUN_ID + '.json';
const select = existsSync(path) && ${JSON.stringify(scenario === 'settled')} ? JSON.parse(readFileSync(path, 'utf8')) : null;
const key = select ? select.sessionId : require('node:crypto').randomUUID();
if (select) {
  const dir = runtime + '/pi-sessions/' + require('node:crypto').createHash('sha256').update(normalized).digest('hex');
  mkdirSync(dir, { recursive: true });
  writeFileSync(dir + '/pi-history-settle.json', JSON.stringify({ v: 1, runId: select.sourceRunId, sessionId: key,
    part: 7, end: 1024, throughSha256: 'ab'.repeat(32), leafId: 'aaaa0001', receiptVersionId: 'v7' }));
}
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(root)} + '/' + key + '.json',
  '--terminal-result-file', ${JSON.stringify(reply)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line.replaceAll('codex-thread-1', key));
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
    const {method, params} = request;
    if (method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (method === 'thread/start' || method === 'thread/resume') frame.result = { thread: { id: key, sessionId: key, cwd: params.cwd }, model: params.model };
    if (method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start' || method === 'thread/resume') {
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? key) + '\\n');
  }
  child.stdin.write(line.replaceAll(key, 'codex-thread-1')+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      const contract = execution.completionContract.contract;
      const lease = { companyId, environmentId, issueId, heartbeatRunId: runId, provider: "boat", leasePolicy: "reuse_by_environment" };
      await db.insert(environmentLeases).values({ ...lease, providerLeaseId: run!.sessionIdBefore ? newBox : oldBox, status: "active" });
      await writeFile(reply, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Noted.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "unknown", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [],
        continuation: { kind: "response_wake", summary: "Wait for the next message.", idempotencyKey: `wait-${runId}` } }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: model,
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, runId),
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
      const opened = driver(execution);
      let picked: Awaited<ReturnType<typeof selectPiRestore>>;
      return { descriptor: async () => (await opened).descriptor(), openSession: async input => (await opened).openSession(input),
        recoverSession: async () => ({ recovered: false, failureClass: "provider_state_incompatible", resumeStateUnavailable: true,
          reason: "No prior session on the new Runner. ".repeat(6) }),
        openReplacementSession: async (input, previous) => {
          picked = await selectPiRestore(db, { stateDirectory: join(root, execution.binding.runId),
            providerLeaseId: newBox, runner: { execute } }, previous);
          await picked?.stage();
          return (await opened).openSession(input);
        },
        confirmRestoredSession: async current => picked ? picked.confirm(current) : false };
    } });
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
    const pointer = async () => (await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId))))[0];
    const send = async (body: string) => api.post(`/api/issues/${issueId}/comments`).send({ body, clientRequestId: randomUUID() }).expect(201);
    const runNext = async () => {
      await waitForCondition("route admitted the message", async () => (await runs()).some(run => run.status === "queued"));
      resetProcessRunAdmissionForTests();
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      closeProcessRunAdmission();
      for (const transport of transports.splice(0)) await transport.transport.close();
      const latest = (await runs()).at(-1)!;
      return latest;
    };
    closeProcessRunAdmission();
    try {
      await send("Keep the first topic.");
      const first = await runNext();
      expect(first.status, first.error ?? "initial turn").toBe("succeeded");
      expect(first.nativeSessionId).toBeTruthy();
      expect((await pointer())?.sessionParamsJson?.sessionId).toBe(first.nativeSessionId);
      if (scenario !== "retirement unproven") await db.update(environmentLeases).set({ status: "expired", releasedAt: new Date(),
        cleanupStatus: "success" }).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, first.id)));
      await send("Continue that topic.");
      const next = await runNext();
      expect(next.status, next.error ?? "next turn").toBe("succeeded");
      expect(next.runnerProfileJson?.piResumeSourceRunId).toBe(first.id);
      expect(next.sessionIdBefore).toBe(first.sessionIdAfter);
      const events = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
        eq(heartbeatRunEvents.agentId, agentId), eq(heartbeatRunEvents.runId, next.id)));
      const restored = events.filter(e => e.eventType === "native.pi_history_restored");
      const breaks = events.filter(e => e.payload?.span === "provider.session.continuity_break");
      if (scenario === "settled") {
        expect(restored).toMatchObject([{ payload: { sourceRunId: first.id, part: 7 } }]);
        expect(breaks).toEqual([]);
        expect(next.sessionIdAfter).toBe(first.sessionIdAfter);
        expect((await pointer())?.sessionDisplayId).toBe(first.sessionIdAfter);
      } else {
        expect(restored).toEqual([]);
        expect(next.sessionIdAfter).not.toBe(first.sessionIdAfter);
        expect(breaks).toMatchObject([{ payload: { reason: "saved_state_unavailable" } }]);
      }
      expect((await readFile(calls, "utf8")).trim().split("\n")).toEqual([`thread/start:${first.sessionIdAfter}`, `thread/start:${next.sessionIdAfter}`]);
    } finally {
      resetProcessRunAdmissionForTests();
      for (const transport of transports.splice(0)) await transport.transport.close();
    }
  }, 120_000);
});
