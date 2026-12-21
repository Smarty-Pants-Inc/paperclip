import { randomUUID } from "node:crypto";
import { chmod, mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq, isNotNull } from "drizzle-orm";
import { beforeAll, expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { armCrashPointForTest } from "@paperclipai/shared/crash-points";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, stopOwnedProcessGroup }
  from "../../__tests__/helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { deliveredQueuedCommentIds, firstTurnDeliveredCommentIds } from "../queued-comment-delivery.js";
import { createNativeRunLogCoverageVerifier } from "./native-run-log-export.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { createObjectRunLogStore } from "../object-run-log-store.js";
import { resolveRunEvidenceStorage } from "../run-evidence-storage.js";

const postgresModule = resolve(import.meta.dirname, "../../../../packages/db/node_modules/postgres");

type AdmissionReport = { moment: string;
  rows?: Array<{ seq: number; eventType: string; createdAt: string; hasAdmission: boolean }>; error?: string };

// The object journal and its S3 boundary are real; only the service endpoint is loopback.
async function setupObjectLog() {
  const { PAPERCLIP_TEST_S3_ENDPOINT: endpoint, PAPERCLIP_TEST_S3_BUCKET: bucket } = process.env;
  vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
  if (endpoint || bucket) {
    if (!endpoint || !bucket) throw new Error("Supply both the isolated S3 endpoint and bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", bucket);
    return () => { vi.unstubAllEnvs(); };
  }
  const { server, snapshot } = createMaintenanceS3Boundary();
  await new Promise<void>((resolveListen, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => { server.off("error", reject); resolveListen(); });
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected loopback object storage");
  vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
  vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
  vi.stubEnv("AWS_SESSION_TOKEN", undefined);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${address.port}`);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
  return async () => {
    vi.unstubAllEnvs();
    await new Promise<void>((resolveClose, reject) => {
      server.close(error => error ? reject(error) : resolveClose());
      server.closeAllConnections();
    });
    expect(snapshot().errors).toEqual([]);
  };
}

function localRunner(db: Db, root: string, proxy: (directory: string, issueId: string) => Promise<string>,
  transports: ReturnType<typeof createRunnerdCodexTransport>[],
  providerArgs: string[] = []): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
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
          codexArgs: ["--state-file", join(directory, "provider.json"), "--durable-turn-ids", "--terminal-result-file", resultFile,
            ...providerArgs],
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
  beforeAll(setupObjectLog);

  type RunCaseOptions = {
    deferredComment?: string;
    beforeNativeRuntimeSelection?: HeartbeatServiceOptions["beforeNativeRuntimeSelection"];
    providerArgs?: string[];
    rejectTurnStart?: boolean;
  };

  async function runCase(options: RunCaseOptions = {}) {
    const { companyId, agentId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const owner = randomUUID(), issueId = randomUUID();
    let deferredCommentId: string | null = null, deferredWakeId: string | null = null;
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
const rejectTurnStart = ${options.rejectTurnStart === true};
const report = entry => appendFileSync(${JSON.stringify(reports)}, JSON.stringify(entry) + '\\n');
const queryAdmission = async () => {
  try {
    const rows = await sql\`
      select e.seq, e.event_type, e.created_at,
        (e.payload ? 'paperclipTurnDispatchAdmission') as has_admission
      from heartbeat_run_events e
      where e.run_id = (
        select id from heartbeat_runs
        where native_issue_id = '${issueId}'::uuid
        order by created_at desc limit 1
      ) and (e.event_type = 'turn.accepted' or e.payload ? 'paperclipTurnDispatchAdmission')
      order by e.seq\`;
    report({ moment: 'turn/start', rows: rows.map(row => ({ seq: Number(row.seq), eventType: row.event_type,
      hasAdmission: row.has_admission === true,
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
    if (rejectTurnStart && frame && frame.method === 'turn/start' && frame.id !== undefined) {
      process.stdout.write(JSON.stringify({ id: frame.id, error: { code: -32000, message: 'dispatch refused' } }) + '\\n');
      return;
    }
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
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: localRunner(db, runtimeRoot, modelProxy, transports, options.providerArgs),
      beforeNativeRuntimeSelection: async runId => {
        if (options.deferredComment) {
          deferredCommentId = randomUUID();
          await db.insert(issueComments).values({ id: deferredCommentId, companyId, issueId,
            authorType: "user", authorUserId: owner, body: options.deferredComment });
          const [deferred] = await db.insert(agentWakeupRequests).values({
            companyId, agentId, source: "automation", triggerDetail: "system",
            reason: "issue_execution_deferred", status: "deferred_issue_execution",
            requestedByActorType: "user", requestedByActorId: owner,
            payload: { issueId, commentId: deferredCommentId, _paperclipWakeContext: {
              issueId, taskId: issueId, wakeReason: "issue_commented", source: "issue.comment",
              wakeCommentId: deferredCommentId, wakeCommentIds: [deferredCommentId] } },
          }).returning({ id: agentWakeupRequests.id });
          deferredWakeId = deferred!.id;
        }
        await options.beforeNativeRuntimeSelection?.(runId);
      },
    });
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
    return { db, heartbeat, companyId, agentId, issueId, wakeId: wake!.id, transports, run: run!, events, reportEntries,
      deferredCommentId, deferredWakeId, connectionString: temporary.connectionString };
  }

  async function cleanup(result: Awaited<ReturnType<typeof runCase>>) {
    for (const bundle of result.transports) await bundle.transport.close().catch(() => undefined);
    for (const bundle of result.transports) await stopOwnedProcessGroup(bundle.evidence().runnerPid, fixture.current.runtimeRoot);
  }

  realProcessIt("persists turn admission before the loopback model receives the prompt and exports canonical acceptance once, in order, in the sealed object-store log", async () => {
    const result = await runCase();
    try {
      const opening = result.reportEntries.find(entry => entry.moment === "turn/start");
      expect(result.run.status, result.run.error ?? "run status").toBe("succeeded");
      expect(opening).toBeDefined();
      expect(opening?.error).toBeUndefined();
      expect(opening?.rows).toHaveLength(1);
      expect(opening?.rows?.[0]).toMatchObject({ hasAdmission: true });
      const admissionAtPrompt = opening!.rows![0]!;
      // The sealed log is read back cold from the object store and verified against every sourced row.
      expect(result.run.logStore).toBe("s3_segments");
      expect(result.run.logRef).toBeTruthy();
      expect(Number(result.run.logBytes ?? 0)).toBeGreaterThan(0);
      const storage = resolveRunEvidenceStorage();
      expect(storage).toBeDefined();
      const reader = createObjectRunLogStore({ provider: storage!.provider, keyPrefix: storage!.keyPrefix || "run-logs",
        assertWriterAuthority: async () => undefined });
      const log = { store: "s3_segments" as const, logRef: result.run.logRef! };
      const { content } = await reader.read(log, { requireSealedBytes: Number(result.run.logBytes) });
      const bytes = Buffer.from(content);
      expect(bytes.length).toBe(Number(result.run.logBytes));
      const verifier = createNativeRunLogCoverageVerifier(result.db, result.companyId, result.wakeId);
      await verifier.write(bytes);
      const through = await verifier.finish();
      expect(through).toBeGreaterThan(0);
      const exported = bytes.toString("utf8").trimEnd().split("\n").flatMap(line => {
        try {
          const chunk = JSON.parse(line).chunk;
          if (typeof chunk !== "string") return [];
          const envelope = JSON.parse(chunk) as { type?: string; event?: PrpEvent };
          return envelope.type === "paperclip.prp.event" && envelope.event ? [envelope.event] : [];
        } catch {
          return [];
        }
      });
      const exportedAccepted = exported.filter(event => event.eventType === "turn.accepted");
      expect(exportedAccepted).toHaveLength(1);
      const submittedIndex = exported.findIndex(event => event.eventType === "turn.submitted");
      const acceptedIndex = exported.findIndex(event => event.eventType === "turn.accepted");
      const completedIndex = exported.findIndex(event => event.eventType === "turn.completed");
      expect(submittedIndex).toBeGreaterThanOrEqual(0);
      expect(acceptedIndex).toBeGreaterThan(submittedIndex);
      expect(completedIndex).toBeGreaterThan(acceptedIndex);
      const sourcedInDbOrder = (await result.db.select({ eventType: heartbeatRunEvents.eventType })
        .from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.companyId, result.companyId), eq(heartbeatRunEvents.runId, result.wakeId),
          isNotNull(heartbeatRunEvents.sourceEventId)))
        .orderBy(asc(heartbeatRunEvents.seq))).map(row => row.eventType);
      expect(exported.map(event => event.eventType)).toEqual(sourcedInDbOrder);
      // Canonical acceptance is appended after its separate pre-dispatch admission marker.
      const accepted = result.events.filter(row => row.eventType === "turn.accepted");
      expect(accepted).toHaveLength(1);
      expect(accepted[0]!.sourceEventId).not.toBeNull();
      expect(admissionAtPrompt.eventType).toBe("turn.dispatch.admitted");
      const acceptedPrp = (accepted[0]!.payload as { prpEvent?: { eventType?: string } } | null)?.prpEvent;
      expect(acceptedPrp?.eventType).toBe("turn.accepted");
      expect(Number(accepted[0]!.seq)).toBeGreaterThan(admissionAtPrompt.seq);
      expect(new Date(accepted[0]!.createdAt).toISOString()).not.toBe(admissionAtPrompt.createdAt);
      const started = result.events.find(row => row.eventType === "turn.started");
      const completed = result.events.find(row => row.eventType === "turn.completed");
      expect(started).toBeDefined();
      expect(completed).toBeDefined();
      expect(admissionAtPrompt.seq).toBeLessThan(Number(started!.seq));
      // Once the provider accepted the turn, the pre-dispatch admission stays in the
      // run's history after the run ends and when a fresh reader reloads it.
      const persistedAdmission = result.events.find(row => row.eventType === "turn.dispatch.admitted");
      expect(persistedAdmission, "persisted pre-dispatch admission").toBeDefined();
      expect(persistedAdmission!.sourceEventId).toBeNull();
      const admissionId = (persistedAdmission!.payload as {
        paperclipTurnDispatchAdmission?: { admissionId?: string };
      } | null)?.paperclipTurnDispatchAdmission?.admissionId;
      expect(typeof admissionId).toBe("string");
      const reloaded = await heartbeatService(createDb(result.connectionString)).listEvents(result.wakeId, 0, 1000);
      const reloadedAdmission = reloaded.find(row => row.eventType === "turn.dispatch.admitted");
      expect(reloadedAdmission, "reloaded pre-dispatch admission").toBeDefined();
      expect((reloadedAdmission!.payload as {
        paperclipTurnDispatchAdmission?: { admissionId?: string };
      } | null)?.paperclipTurnDispatchAdmission?.admissionId).toBe(admissionId);
      expect(reloaded.some(row => row.eventType === "turn.accepted" && row.sourceEventId !== null)).toBe(true);
      // Both timestamps are written by the database; no model clock is compared.
      expect(new Date(accepted[0]!.createdAt).getTime())
        .toBeLessThanOrEqual(new Date(completed!.createdAt).getTime());
    } finally {
      await cleanup(result);
    }
  }, 120_000);

  realProcessIt("abandons a pre-dispatch admission whose dispatch never got accepted and leaves no published row", async () => {
    const result = await runCase({ rejectTurnStart: true });
    try {
      expect(result.run.status, result.run.error ?? "run status").toBe("failed");
      expect(result.events.filter(row => row.eventType === "turn.dispatch.admitted")).toEqual([]);
      expect(result.events.filter(row => row.eventType === "turn.accepted" && row.sourceEventId !== null)).toEqual([]);
      const reloaded = await heartbeatService(createDb(result.connectionString)).listEvents(result.wakeId, 0, 1000);
      expect(reloaded.filter(row => row.eventType === "turn.dispatch.admitted")).toEqual([]);
      expect(reloaded.filter(row => row.eventType === "turn.accepted" && row.sourceEventId !== null)).toEqual([]);
    } finally {
      await cleanup(result);
    }
  }, 120_000);

  realProcessIt("does not count sealed first-turn queued input delivered when the controller crashes after admission and before provider start", async () => {
    const disarm = armCrashPointForTest("native.turn_dispatch.after_admission_before_provider_start");
    let result: Awaited<ReturnType<typeof runCase>>;
    try {
      result = await runCase({ deferredComment: "Please include the staging logs too." });
    } finally {
      disarm();
    }
    try {
      expect(result.run.status, result.run.error ?? "run status").toBe("failed");
      expect(result.reportEntries.filter(entry => entry.moment === "turn/start")).toEqual([]);
      expect(result.deferredCommentId).toBeTruthy();
      expect(result.deferredWakeId).toBeTruthy();
      // The crash happened after admission was durable and after the first turn sealed its queued input,
      // but before any provider acceptance event could exist.
      const receipt = readFirstTurnQueuedInputReceipt(result.run);
      expect(receipt?.commentIds).toEqual([result.deferredCommentId]);
      const admission = result.events.find(row =>
        (row.payload as Record<string, unknown> | null)?.paperclipTurnDispatchAdmission != null);
      expect(admission).toBeDefined();
      expect(result.events.some(row => row.eventType === "turn.submitted")).toBe(false);
      expect(result.events.some(row => row.eventType === "turn.started")).toBe(false);
      expect(result.events.filter(row => row.eventType === "turn.accepted" && row.sourceEventId !== null)).toEqual([]);
      const scope = { companyId: result.companyId, issueId: result.issueId, agentId: result.agentId };
      const delivered = await deliveredQueuedCommentIds(result.db, { ...scope, commentIds: [result.deferredCommentId!] });
      expect([...delivered]).toEqual([]);
      const firstTurn = await firstTurnDeliveredCommentIds(result.db, { ...scope, commentIds: [result.deferredCommentId!] });
      expect([...firstTurn]).toEqual([]);
      // The saved wake still holds the message (promoted or still deferred), never cancelled as delivered.
      const [wake] = await result.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, result.deferredWakeId!));
      expect(wake).toBeDefined();
      expect(wake!.status).not.toBe("cancelled");
    } finally {
      await cleanup(result);
    }
  }, 120_000);
});
