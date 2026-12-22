// Fork integration test: a real embedded Postgres, real heartbeat, real runnerd and a
// fixture Pi provider. It proves the conversation survives a secret rotation on a Pi
// agent, the launched provider receives the CURRENT secret value (compared by hash,
// never printed), and neither secret value reaches session metadata or logs. It also
// proves the opposite: taking the agent's grant away for a key its project binds too
// starts a new provider thread.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import {
  agents,
  agentTaskSessions,
  authUsers,
  companies,
  companyMemberships,
  companySecretBindings,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  projects,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import {
  createNativeSessionBackend,
  createRunnerdCodexTransport,
  defaultCapabilityRunnerdBinary,
  type NativeExecutionInput,
} from "../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../realtime/runner-prp-ws.js";
import { heartbeatService } from "../services/heartbeat.js";
import { secretService } from "../services/secrets.js";

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

describeEmbeddedPostgres("a Pi conversation across a secret rotation through the real Runner (fork)", () => {
  const fixture = nativeRestartFixture();

  /** One Pi agent bound to SERVICE_TOKEN, its task, and a wake that drives the real Runner; its project may bind the same key. */
  async function startAgent(options: { projectSecret?: string } = {}) {
    const { companyId, runtimeRoot, paperclipHome, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId);
    const proxy = join(root, "pi-proxy"), report = join(root, "reply.json");
    const calls = join(root, "calls"), envLog = join(root, "provider-env.log");
    const providerState = join(root, "provider.json");
    await mkdir(root, { recursive: true });
    await writeFile(calls, "");
    await writeFile(envLog, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { createHash } = require('node:crypto');
const { createInterface } = require('node:readline');
const raw = process.env.SERVICE_TOKEN;
appendFileSync(${JSON.stringify(envLog)}, JSON.stringify({
  event: 'provider_start',
  present: typeof raw === 'string' && raw.length > 0,
  valueHash: createHash('sha256').update(raw ?? '').digest('hex'),
}) + '\\n');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(providerState)},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input: child.stdout}).on('line', line => {
  const frame = JSON.parse(line);
  const request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request) {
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
createInterface({input: process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'thread/start' || method === 'thread/resume') {
    appendFileSync(${JSON.stringify(calls)}, method + ':' + (params.threadId ?? '-') + '\\n');
  }
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });

    const firstSecret = randomUUID(), secondSecret = randomUUID();
    const secrets = secretService(db);
    const secret = await secrets.create(companyId, { name: `SERVICE_TOKEN_${agentId}`, provider: "local_encrypted", value: firstSecret });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn",
        env: { SERVICE_TOKEN: { type: "secret_ref", secretId: secret.id } } }, runtimeConfig: {}, permissions: {} });
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId,
      configPath: "env.SERVICE_TOKEN" });
    let projectId: string | null = null;
    if (options.projectSecret) {
      const projectSecret = await secrets.create(companyId, { name: `PROJECT_SERVICE_TOKEN_${agentId}`, provider: "local_encrypted", value: options.projectSecret });
      const env = { SERVICE_TOKEN: { type: "secret_ref" as const, secretId: projectSecret.id, version: "latest" as const } };
      const [project] = await db.insert(projects).values({ companyId, name: "Shared key project", env }).returning();
      projectId = project!.id;
      await secrets.syncEnvBindingsForTarget(companyId, { targetType: "project", targetId: projectId }, env);
    }
    await db.insert(issues).values({ id: issueId, companyId, title: "Secret rotation continuity", status: "in_progress", priority: "medium",
      projectId, assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    async function driver(execution: NativeExecutionInput, environment: () => Readonly<Record<string, string>>) {
      const { runId } = execution.binding;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = execution.completionContract.contract;
      await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Rotated secret turn checked.",
        completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
        const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model",
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [],
          stateDirectory: join(root, execution.session.normalizedSessionId!), environment: environment(),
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
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: (execution, context) => {
        const environment = () => context?.runnerEnvironment?.() ?? {};
        const backend = driver(execution, environment);
        return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
          recoverSession: async (session, options) => (await backend).recoverSession!(session, options) };
      },
    });
    async function drain() {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (const bundle of transports.splice(0)) await bundle.transport.close();
      return db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
        .orderBy(asc(heartbeatRuns.createdAt));
    }
    async function wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return drain();
    }
    async function providerRecord() {
      const lines = async (file: string) => (await readFile(file, "utf8")).trim().split("\n").filter(Boolean);
      return { calls: await lines(calls), starts: (await lines(envLog)).map(line => JSON.parse(line) as {
        event: string; present: boolean; valueHash: string;
      }) };
    }
    return { db, companyId, agentId, issueId, paperclipHome, root, calls, envLog, secret, secrets, firstSecret, secondSecret, wake, providerRecord };
  }

  realProcessIt("keeps the thread, delivers the current secret, and leaks no secret value", async () => {
    const { db, companyId, agentId, issueId, paperclipHome, root, calls, envLog, secret, firstSecret, secondSecret, wake } = await startAgent();
    const [first] = await wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    const firstCheckpoint = first!.runnerProfileJson!.sessionCheckpoint as { sessionId: string; providerSessionId: string };
    const firstCalls = (await readFile(calls, "utf8")).trim().split("\n").filter(Boolean);
    const firstEnv = (await readFile(envLog, "utf8")).trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as {
      event: string; present: boolean; valueHash: string;
    });
    expect(firstCalls).toEqual(["thread/start:-"]);
    expect(firstEnv).toMatchObject([{ event: "provider_start", present: true, valueHash: sha256(firstSecret) }]);

    await secretService(db).rotate(secret.id, { value: secondSecret, preserveAiSessionEpoch: true });
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));

    const runs = await wake();
    const second = runs[1];
    expect(second?.status, second?.error ?? "second turn").toBe("succeeded");
    const secondCalls = (await readFile(calls, "utf8")).trim().split("\n").filter(Boolean);
    const envEntries = (await readFile(envLog, "utf8")).trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as {
      event: string; present: boolean; valueHash: string;
    });
    console.log("[secret-env-runner-rotation]", JSON.stringify({
      firstRunId: first!.id, secondRunId: second!.id,
      firstNativeSessionId: first!.nativeSessionId, secondNativeSessionId: second!.nativeSessionId,
      firstCheckpointSessionId: firstCheckpoint.sessionId,
      calls: secondCalls,
      providerStarts: envEntries.map(entry => ({ present: entry.present, valueHash: entry.valueHash })),
    }));
    expect(second!.nativeSessionId).toBe(first!.nativeSessionId);
    expect(secondCalls).toEqual(["thread/start:-", `thread/resume:${firstCheckpoint.sessionId}`]);
    expect(envEntries).toHaveLength(2);
    expect(envEntries[0]).toMatchObject({ present: true, valueHash: sha256(firstSecret) });
    expect(envEntries[1]).toMatchObject({ present: true, valueHash: sha256(secondSecret) });
    expect(envEntries[1]!.valueHash).not.toBe(envEntries[0]!.valueHash);

    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const sessions = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
    const runsForAgent = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, companyId));
    const issueRows = await db.select().from(issues).where(eq(issues.id, issueId));
    const metadataAndLogs = JSON.stringify({ agent, sessions, runs: runsForAgent, events, issueRows });
    expect(metadataAndLogs).not.toContain(firstSecret);
    expect(metadataAndLogs).not.toContain(secondSecret);

    async function scanDirectory(directory: string) {
      const entries = await readdir(directory, { recursive: true, withFileTypes: true });
      const texts: string[] = [];
      for (const entry of entries) {
        if (!entry.isFile()) continue;
        const filePath = join(entry.parentPath, entry.name);
        const contents = await readFile(filePath);
        texts.push(contents.toString("utf8"));
      }
      return texts.join("\n");
    }
    const fileLogs = `${await scanDirectory(root)}\n${await scanDirectory(paperclipHome)}`;
    expect(fileLogs).not.toContain(firstSecret);
    expect(fileLogs).not.toContain(secondSecret);
  }, 180_000);

  realProcessIt("starts a new thread when the agent's grant for a key its project also binds is removed", async () => {
    const projectSecret = randomUUID();
    const { db, companyId, agentId, issueId, secrets, wake, providerRecord } = await startAgent({ projectSecret });
    const [first] = await wake();
    expect(first?.status, first?.error ?? "first turn").toBe("succeeded");
    const before = await providerRecord();
    expect(before.calls).toEqual(["thread/start:-"]);

    // The agent save that takes the grant away: the configuration and its binding go together.
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterConfig: { ...(agent!.adapterConfig as Record<string, unknown>), env: {} } }).where(eq(agents.id, agentId));
    await secrets.syncEnvBindingsForTarget(companyId, { targetType: "agent", targetId: agentId }, {});
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));

    const second = (await wake())[1];
    expect(second?.status, second?.error ?? "second turn").toBe("succeeded");
    const after = await providerRecord();
    console.log("[secret-env-runner-overlap-removal]", JSON.stringify({
      firstRunId: first!.id, secondRunId: second!.id,
      firstNativeSessionId: first!.nativeSessionId, secondNativeSessionId: second!.nativeSessionId,
      calls: after.calls, providerStarts: after.starts.map(({ present, valueHash }) => ({ present, valueHash })),
    }));
    // The project's secret is the delivered value on both turns; only the grants behind it changed.
    expect(after.starts.map(entry => entry.valueHash)).toEqual([sha256(projectSecret), sha256(projectSecret)]);
    expect.soft(after.calls).toEqual(["thread/start:-", "thread/start:-"]);
    expect.soft(second!.nativeSessionId).not.toBe(first!.nativeSessionId);
  }, 180_000);
});
