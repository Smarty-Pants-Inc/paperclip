import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues,
  type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, stopOwnedProcessGroup }
  from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";

const postgresModule = resolve(import.meta.dirname, "../../../../packages/db/node_modules/postgres");

type AdmissionReport = { moment: string; rows?: Array<{ seq: number; eventType: string; createdAt: string }>; error?: string };

function localRunner(db: Db, root: string, proxy: (directory: string, issueId: string) => Promise<string>,
  transports: ReturnType<typeof createRunnerdCodexTransport>[]): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    const { companyId, runId } = execution.binding;
    const ready = (async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [issue] = await db.select().from(issues).where(eq(issues.id, execution.binding.issueId));
      const normalizedSessionId = execution.session.normalizedSessionId!;
      const directory = join(root, normalizedSessionId);
      const home = join(directory, "home");
      await mkdir(home, { recursive: true });
      const resultFile = join(directory, "result.json");
      const { revision, criteria } = execution.completionContract.contract;
      await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Answered immediately.", completionClaim: { contractRevision: revision, objectiveSatisfied: true,
          criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const proxyPath = await proxy(directory, execution.binding.issueId);
      const environment = { CODEX_HOME: home, PATH: process.env.PATH };
      const launch = () => {
        const bundle = createRunnerdCodexTransport({
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: proxyPath,
          codexArgs: ["--state-file", join(directory, "provider.json"), "--durable-turn-ids", "--terminal-result-file", resultFile],
          stateDirectory: directory, environment, sourceCodexHome: home,
          ...("runtimeContext" in execution ? { runtimeContext: execution.runtimeContext, runnerRuntimeContext: execution.runtimeContext } : {}),
          lifecyclePolicy: execution.session.lifecyclePolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: `lease-${normalizedSessionId}`,
            normalizedSessionId, runId, turnId: randomUUID(), itemId: randomUUID() },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      };
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, environment, codexTransportFactory: launch });
    })();
    return {
      descriptor: async () => (await ready).descriptor(),
      openSession: async input => (await ready).openSession(input),
      recoverSession: async (snapshot, options) => (await ready).recoverSession!(snapshot, options),
    };
  };
}

describeEmbeddedPostgres("native turn admission before provider dispatch", () => {
  const fixture = nativeRestartFixture();

  async function runCase() {
    const { companyId, agentId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const owner = randomUUID(), issueId = randomUUID();
    const reports = join(runtimeRoot, `reports-${randomUUID()}.jsonl`);
    await writeFile(reports, "");
    const modelProxy = async (directory: string, _issueId: string) => {
      const directoryPath = join(runtimeRoot, `proxy-${randomUUID()}`);
      await mkdir(directoryPath, { recursive: true });
      const proxyPath = join(directoryPath, "codex-proxy.cjs");
      const script = `#!/usr/bin/env node
const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const postgres = require(${JSON.stringify(postgresModule)});
const sql = postgres(${JSON.stringify(temporary.connectionString)}, { max: 1, connect_timeout: 5, idle_timeout: 5 });
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, process.argv.slice(2), { stdio: ['pipe', 'pipe', 'inherit'] });
const report = entry => appendFileSync(${JSON.stringify(reports)}, JSON.stringify(entry) + '\\n');
const queryAdmission = async () => {
  try {
    const rows = await sql\`
      select e.seq, e.event_type, e.created_at
      from heartbeat_run_events e
      where e.run_id = (
        select id from heartbeat_runs
        where native_issue_id = '${issueId}'::uuid
        order by created_at desc limit 1
      ) and e.event_type = 'turn.accepted'
      order by e.seq\`;
    report({ moment: 'turn/start', rows: rows.map(row => ({ seq: Number(row.seq), eventType: row.event_type,
      createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : String(row.created_at) })) });
  } catch (error) {
    report({ moment: 'turn/start', error: String(error) });
  }
};
let chain = Promise.resolve();
createInterface({ input: process.stdin }).on('line', line => {
  chain = chain.then(async () => {
    let frame = null;
    try { frame = JSON.parse(line); } catch {}
    if (frame && frame.method === 'turn/start') await queryAdmission();
    child.stdin.write(line + '\\n');
  }).catch(error => { report({ moment: 'proxy-error', error: String(error) }); child.stdin.write(line + '\\n'); });
});
createInterface({ input: child.stdout }).on('line', line => process.stdout.write(line + '\\n'));
process.stdin.on('end', () => { void chain.finally(() => child.stdin.end()); });
child.on('exit', code => { void sql.end({ timeout: 1 }).finally(() => process.exit(code ?? 0)); });
`;
      await writeFile(proxyPath, script, { mode: 0o700 });
      await chmod(proxyPath, 0o700);
      return proxyPath;
    };
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: localRunner(db, runtimeRoot, modelProxy, transports) });
    await db.insert(authUsers).values({ id: owner, name: "Member", email: `${owner}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, membershipRole: "owner", status: "active" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const cwd = join(runtimeRoot, issueId);
    await mkdir(cwd);
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex", model: "test-model", cwd,
      lifecycleMode: "per_turn" } }).where(eq(agents.id, agentId));
    await db.insert(issues).values({ id: issueId, companyId, title: "Admit before prompt", status: "in_progress", workMode: "standard",
      responsibleUserId: owner, assigneeAgentId: agentId,
      workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } });
    const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    expect(wake).not.toBeNull();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.id));
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, wake!.id))
      .orderBy(asc(heartbeatRunEvents.seq));
    const reportEntries = (await readFile(reports, "utf8")).trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as AdmissionReport);
    return { db, heartbeat, companyId, agentId, issueId, wakeId: wake!.id, transports, run: run!, events, reportEntries };
  }

  realProcessIt("persists turn admission before the loopback model receives the prompt, and an immediately answering model leaves later state consistent", async () => {
    const result = await runCase();
    try {
      const opening = result.reportEntries.find(entry => entry.moment === "turn/start");
      expect(result.run.status, result.run.error ?? "run status").toBe("succeeded");
      expect(opening).toBeDefined();
      expect(opening?.error).toBeUndefined();
      expect(opening?.rows?.length).toBeGreaterThan(0);
      expect(opening?.rows?.[0]).toMatchObject({ eventType: "turn.accepted" });
      const admissionAtPrompt = opening!.rows![0]!;
      // Reverse order: the admission is already durable when the model answers
      // immediately. The later canonical acceptance adopts that same row (same
      // sequence and admission time) instead of inserting a second one.
      const accepted = result.events.filter(row => row.eventType === "turn.accepted");
      expect(accepted).toHaveLength(1);
      expect(Number(accepted[0]!.seq)).toBe(admissionAtPrompt.seq);
      expect(new Date(accepted[0]!.createdAt).toISOString()).toBe(admissionAtPrompt.createdAt);
      const started = result.events.find(row => row.eventType === "turn.started");
      const completed = result.events.find(row => row.eventType === "turn.completed");
      expect(started).toBeDefined();
      expect(completed).toBeDefined();
      expect(admissionAtPrompt.seq).toBeLessThan(Number(started!.seq));
      // Both timestamps are written by the database; no model clock is compared.
      expect(new Date(accepted[0]!.createdAt).getTime())
        .toBeLessThanOrEqual(new Date(completed!.createdAt).getTime());
    } finally {
      for (const bundle of result.transports) await bundle.transport.close().catch(() => undefined);
      for (const bundle of result.transports) await stopOwnedProcessGroup(bundle.evidence().runnerPid, fixture.current.runtimeRoot);
    }
  }, 120_000);
});
