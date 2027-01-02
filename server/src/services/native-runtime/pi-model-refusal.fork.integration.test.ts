import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, desc, eq, ne, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environments, environmentLeases, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { createNativeControllerRecovery, importNativeControllerRecovery } from "./native-controller-recovery.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { heartbeatService } from "../heartbeat.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import * as nativeExecutor from "./native-session-executor.js";
import { migrateRunnerdStateRootForExecution, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeRunnerCheckpointRegistration, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const question = "Check the violet parcel.";
const original = "example/first";
const changed = "example/second";

// Plain bytes: on some disks a cloned copy of a file that was just written waits until the disk has synced.
const copyFile = async (from: string, to: string) => writeFile(to, await readFile(from), { mode: 0o700 });

// The synthetic app server uses a constant thread id. Give each new provider conversation
// its own id on the wire, and count messages at turn/start, not in the prepared envelope.
async function writePack(root: string, name: string, catalog: string[], scenario: string) {
  // A cold launch retains the same command path. Stage the mapped pack's
  // command at that path, exactly as the deployed driver sees it.
  const pack = join(root, name);
  await mkdir(pack);
  await writeFile(join(pack, "pi-proxy"), `#!${process.execPath}
const { spawn } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const { appendFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const scenario = ${JSON.stringify(scenario)};
const declined = require("node:fs").existsSync(__dirname + "/declined");
const failTurn = declined || ["policy", "started"].includes(scenario) && require("node:fs").existsSync(__dirname + "/frames");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", __dirname + "/provider.json",
  ...(failTurn ? ["--fail-turn-immediately"] : ["--terminal-result-file", __dirname + "/reply"]), "--durable-turn-ids"], {stdio:["pipe","pipe","inherit"]});
const send = frame => process.stdout.write(JSON.stringify(frame)+"\\n");
const record = data => appendFileSync(__dirname + "/frames", JSON.stringify(data)+"\\n");
let thread;
createInterface({input:child.stdout}).on("line", line => {
  const frame = JSON.parse(line.replaceAll("codex-thread-1", thread));
  if (frame.result?.thread) frame.result.thread.sessionId = thread;
  if (failTurn && frame.method === "turn/completed" && frame.params.turn.status === "failed") {
    const policy = declined || scenario === "policy";
    const message = "Provider declined this request.";
    const code = policy ? "provider_policy_refusal" : "model_not_found";
    frame.params.turn.error = { code, message, providerFailure: { schema: "paperclip.provider-failure.v1",
      provider: "pi_rpc", phase: "turn", category: policy ? "invalid_request" : "model_unavailable",
      providerCode: code, retryability: "requires_action", message } };
  }
  send(frame);
});
createInterface({input:process.stdin}).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "thread/resume" || method === "thread/start") {
    const refused = !failTurn && !${JSON.stringify(catalog)}.includes(params.model) && (method === "thread/resume" || scenario === "unavailable");
    thread = params.threadId ?? randomUUID();
    record({ method, thread, pack: ${JSON.stringify(name)}, model: params.model, refused });
    if (refused) {
      if (scenario === "missing") {
        send({ id, error: { code: -32600, message: "thread not found: " + thread } });
        return;
      }
      const category = ["authentication", "quota_exhausted"].includes(scenario) ? scenario : scenario === "reason not saved" ? "authentication" : "model_unavailable";
      const message = category === "model_unavailable" ? "pi_model_not_in_catalog: " + params.model : category;
      const providerFailure = { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup",
        category, retryability: "requires_action", message };
      send({ id, error: { code: -32000, message, data: { providerFailure } } });
      return;
    }
  }
  if (method === "turn/start") record({ method, thread, messages: line.split(${JSON.stringify(question)}).length - 1 });
  child.stdin.write(line.replaceAll(thread, "codex-thread-1")+"\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`, { mode: 0o700 });
  const mapped = providerPackPathForEnvironment("fixture", {
    PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: JSON.stringify({ fixture: pack }),
  });
  const command = join(root, "pi-proxy");
  await copyFile(join(mapped!, "pi-proxy"), command);
  return command;
}

describeEmbeddedPostgres("model selection on a saved Pi conversation", () => {
  const fixture = nativeRestartFixture();
  const executeNative = nativeExecutor.executePaperclipNativeSession;
  afterEach(() => { vi.restoreAllMocks(); });
  realProcessIt.each(["resume only", "unavailable", "same pack", "successor pack", "reset", "missing", "authentication", "quota_exhausted", "policy", "started",
    "reason not saved", "warm", "warm, last answer on another server",
    "warm, last answer on another server and without a record of its settings",
    "warm, last turn failed", "warm, last turn stopped", "written during the refusal", "warm, written during the refusal",
    "model put back later, written during the refusal", "the task's own model, written during the refusal"])("selects the conversation: %s", async scenario => {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const warm = scenario.startsWith("warm"), moved = scenario.includes("on another server"), unrecorded = scenario.includes("without a record");
    const ended = scenario === "warm, last turn failed" ? "failed" : scenario === "warm, last turn stopped" ? "cancelled" : null;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId);
    await mkdir(root);
    const command = await writePack(root, "first", [original], scenario);
    const environmentLeaseId = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Member", email: owner + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, membershipRole: "owner", status: "active" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const config = { provider: "pi_rpc", model: original, lifecycleMode: warm ? "warm" : "per_turn" };
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: config, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Parcels", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const spans: Record<string, unknown>[] = [];
    const resumed: Record<string, unknown>[] = [];
    let directory = "", supervisor = "", projection = "", server = "one";
    const environmentId = randomUUID(), providerLeaseId = randomUUID(), remoteCwd = join(root, "workspace");
    const target = (leaseId: string, outcome: "created" | "resumed"): AdapterSandboxExecutionTarget => ({
      kind: "remote", transport: "sandbox", providerKey: "boat", environmentId, leaseId, remoteCwd,
      sandboxLeaseAcquisition: { outcome, providerLeaseId },
      runner: { async execute({ command, args, timeoutMs }) {
        const startedAt = new Date().toISOString();
        const result = spawnSync(command, args ?? [], { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
        if (result.error) throw result.error;
        return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal,
          timedOut: false, stdout: result.stdout, stderr: result.stderr };
      } },
    });
    if (warm) {
      await mkdir(remoteCwd);
      await db.insert(environments).values({ id: environmentId, name: "Retained " + environmentId, driver: "sandbox" });
    }
    vi.spyOn(nativeExecutor, "executePaperclipNativeSession").mockImplementation(async options => {
      const { onEvent, onSpanEvent, onEventBatch } = options;
      const seen = (event: { payload?: Record<string, unknown> }) => {
        if (event.payload?.span === "provider.session.continuity_break") spans.push(event.payload);
      };
      options = { ...options,
        onEvent: onEvent && (async event => { seen(event); await onEvent(event); }),
        onSpanEvent: onSpanEvent && (async event => { seen(event); await onSpanEvent(event); }),
        onEventBatch: onEventBatch && (async events => { events.forEach(seen); await onEventBatch(events); }) };
      if (!warm) return executeNative(options);
      // The retained box is a directory: the real Runner's own bytes, and nothing of the controller.
      const { runId } = options.execution.binding, leaseId = randomUUID(), outcome = directory ? "resumed" : "created";
      const state = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
        createHash("sha256").update(options.execution.session.normalizedSessionId!).digest("hex"), "runner");
      if (directory) {
        await mkdir(state, { recursive: true });
        await copyFile(join(directory, "runner", "runner-state.json"), join(state, "runner-state.json"));
      } else {
        // The first turn runs on server one.
        directory = scopedRunnerdStateRoot(options.execution);
        supervisor = nativeExecutor.nativeControllerMigrationDescriptor(options.execution, `sha256:${"0".repeat(64)}`).supervisorPath;
      }
      await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId,
        status: "active", provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
      const stateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
      // Each server has its own files: the Runner journal's projection and the warm supervisor's checkpoint.
      const files = join(root, "server-" + server);
      await mkdir(files, { recursive: true });
      await rm(supervisor, { force: true });
      if (existsSync(join(files, "supervisor.json"))) await copyFile(join(files, "supervisor.json"), supervisor);
      process.env.PAPERCLIP_RUNNER_STATE_DIR = join(files, "state");
      projection = scopedRunnerdStateRoot(options.execution);
      try { return await executeNative({ ...options, runnerExecutionTarget: target(leaseId, outcome) }); }
      finally {
        await nativeExecutor.closeIdleWarmNativeSessionsForRestart();
        if (existsSync(supervisor)) await copyFile(supervisor, join(files, "supervisor.json"));
        await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, leaseId));
        if (stateDirectory === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
        else process.env.PAPERCLIP_RUNNER_STATE_DIR = stateDirectory;
      }
    });
    let refusedRunId: string | undefined;
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const normalizedSessionId = execution.session.normalizedSessionId!;
      const ready = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        if (!warm && transports.length) {
          // This turn follows the one before it at once: wake() hasn't closed that one's Runner and restored its journal yet.
          await Promise.allSettled(transports.splice(0).map(bundle => bundle.transport.close()));
          const [before] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId), ne(heartbeatRuns.id, runId)))
            .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
          await restoreNativeRunnerCheckpoint(db, { companyId, issueId, runId: before!.id }, directory);
        }
        if (refusedRunId && ["same pack", "successor pack"].includes(scenario)) {
          // A second controller has only the database journal; the Runner's lifecycle
          // is in the retained workspace. Read the real daemon's bytes through the
          // same shell transport as a resumed sandbox, before the next attachment.
          const prior = refusedRunId;
          refusedRunId = undefined;
          const projection = join(root, "controller");
          const state = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
            createHash("sha256").update(normalizedSessionId).digest("hex"), "runner");
          await mkdir(state, { recursive: true });
          await copyFile(join(directory, "runner", "runner-state.json"), join(state, "runner-state.json"));
          await mkdir(projection);
          const priorStateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
          const leaseId = randomUUID();
          await db.insert(environments).values({ id: environmentId, name: "Retained " + environmentId, driver: "sandbox" });
          await db.insert(environmentLeases).values([prior, runId].map(id => ({
            id: id === prior ? randomUUID() : leaseId, companyId, issueId, environmentId, heartbeatRunId: id,
            status: id === prior ? "released" : "active", provider: "boat", providerLeaseId,
            leasePolicy: "reuse_by_environment", metadata: { remoteCwd },
          })));
          try {
            process.env.PAPERCLIP_RUNNER_STATE_DIR = projection;
            await migrateRunnerdStateRootForExecution({ db, execution, runnerExecutionTarget: target(leaseId, "resumed"),
              allowVerifiedBackup: true, allowLocalRecovery: false });
            const receipt = await readFile(join(scopedRunnerdStateRoot(execution), "plugin-runner-state.json"), "utf8");
            expect(JSON.parse(receipt)).toMatchObject({ runId: prior, lifecycle: "suspended" });
            console.info("RESTORED", JSON.stringify({ scenario, runId: prior, lifecycle: "suspended" }));
          } finally {
            if (priorStateDirectory === undefined) delete process.env.PAPERCLIP_RUNNER_STATE_DIR;
            else process.env.PAPERCLIP_RUNNER_STATE_DIR = priorStateDirectory;
          }
        }
        const { revision, criteria } = execution.completionContract.contract;
        const waiting = ["same pack", "successor pack", "reset"].includes(scenario) && !directory;
        await writeFile(join(root, "reply"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: waiting ? "yielded" : "done",
          ...(waiting ? { continuation: { kind: "response_wake", summary: "Wait for a parcel", idempotencyKey: "wait-" + runId } } : {}),
          summary: "Checked.", completionClaim: { contractRevision: revision, objectiveSatisfied: !waiting,
            criteria: criteria.map(c => ({ criterionId: c.id, status: waiting ? "unknown" : "satisfied", evidenceRefs: [] })), remainingWork: [] },
          evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
        const runnerInstanceId = run!.runnerInstanceId!;
        return createNativeSessionBackend(execution, { runnerInstanceId, codexTransportFactory: recovery => {
          if (!warm) directory = recovery?.persistedSession || !transports.length ? scopedRunnerdStateRoot(execution) : join(root, runId);
          // The Runner's launcher continues the journal that this server's files hold, as in production.
          const journal = join("control-plane", "control-plane-state.json");
          if (warm && existsSync(join(projection, journal)))
            writeFileSync(join(directory, journal), readFileSync(join(projection, journal)), { mode: 0o600 });
          const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: command, piRpcModel: execution.provider.model ?? undefined,
            runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer, codexArgs: [],
            stateDirectory: directory, lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId, environmentLeaseId, runId, normalizedSessionId,
              turnId: "turn-" + runId, itemId: "item-" + runId },
            controlPlaneRegistration: async authority => {
              const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
              await nativeRunnerCheckpointRegistration({ db, binding: execution.binding, bootId: row!.controllerBootId! })(authority);
              return registerRunnerPrpAuthority({ companyId, runId, authority });
            },
          });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return { descriptor: async () => (await ready).descriptor(), openSession: async input => (await ready).openSession(input),
        recoverSession: async (snapshot, options) => {
          resumed.push({ cursor: snapshot.cursor, thread: snapshot.sessionId,
            supervisor: warm && existsSync(supervisor) ? JSON.parse(await readFile(supervisor, "utf8")).snapshot.identity.runId : null });
          console.info("RESUMED", JSON.stringify(resumed.at(-1)));
          const result = await (await ready).recoverSession!(snapshot, options);
          console.info("REC", JSON.stringify({ policy: snapshot.providerRecoveryPolicy, recovered: result.recovered, category: result.providerFailure?.category }));
          return result;
        } };
    } });
    let skip = 0;
    const frames = async () => (await readFile(join(root, "frames"), "utf8")).trim().split("\n").slice(skip).map(line => JSON.parse(line));
    async function say(body: string) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    }
    async function wake(body: string, model: string, meanwhile?: () => Promise<unknown>) {
      await db.update(agents).set({ adapterConfig: { ...config, model } }).where(eq(agents.id, agentId));
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await say(body);
      await heartbeat.resumeQueuedRuns();
      await meanwhile?.();
      await heartbeat.drainActiveRunExecutions();
      if (ended) {
        const [latest] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
        expect(latest!.errorCode, `"${body}": ${latest!.error}`).not.toBe("native_session_interrupted");
      }
      const closes = await Promise.allSettled(transports.splice(0).map(bundle => bundle.transport.close()));
      expect.soft(closes.filter(close => close.status === "rejected")).toHaveLength(0);
      if (projection) {
        await mkdir(join(projection, "control-plane"), { recursive: true, mode: 0o700 });
        await copyFile(join(directory, "control-plane", "control-plane-state.json"), join(projection, "control-plane", "control-plane-state.json"));
      }
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
      const run = runs.at(-1)!;
      // Local Runner, DB journal: restore its actual projection for the next cold rotation.
      const saved = await restoreNativeRunnerCheckpoint(db, { companyId, issueId, runId: run.id }, directory);
      const commands = [...saved?.records ?? []].filter(([key]) => key.startsWith("command:")).map(([, data]) => {
        const c = JSON.parse(data);
        return [c.type, c.status];
      });
      console.info("LEDGER", JSON.stringify({ commands, lifecycle: JSON.parse(await readFile(join(directory, "runner", "runner-state.json"), "utf8")).lifecycle }));
      if (warm) {
        const envelope = JSON.parse(await readFile(supervisor, "utf8"));
        // A test backend stands in for the Runner's launcher, so the server leaves its recovery record to the
        // import that adopts the supervisor file.
        if (run.status === "succeeded" && !(unrecorded && server === "two")) expect(await importNativeControllerRecovery(db, { companyId, agentId, issueId, runId: run.id,
          normalizedSessionId: run.nativeSessionId!, expectedConfigDigest: envelope.configDigest, supervisor: envelope })).toEqual({ kind: "imported" });
        // A turn that failed has the same record beside its saved session; the server writes it when it launches the Runner itself.
        if (run.status === "failed" && run.errorCode !== "native_provider_model_rejected") await db.update(heartbeatRuns).set({
          runnerProfileJson: { ...run.runnerProfileJson, nativeControllerRecovery: createNativeControllerRecovery(
            run.runnerProfileJson!.sessionCheckpoint as never,
            { configDigest: envelope.configDigest, processConfigDigest: envelope.processConfigDigest ?? null },
            { runId: run.id, runnerInstanceId: run.runnerInstanceId!, normalizedSessionId: run.nativeSessionId! }) },
        }).where(eq(heartbeatRuns.id, run.id));
      }
      const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      console.info("OBS", JSON.stringify({ scenario, n: runs.length, id: run.id, status: run.status, code: run.errorCode,
        error: run.error?.slice(0,350), proof: run.runnerProfileJson?.failedBeforeProviderTurn, writer: pointer?.lastRunId,
        session: run.nativeSessionId, frames: await frames().catch(() => []) }));
      return { run, pointer };
    }
    let first = await wake("Check the blue parcel.", original);
    expect(first.run.status, first.run.error ?? "first turn").toBe("succeeded");
    const thread = (await frames())[0].thread;
    expect(thread).toBeTruthy();
    if (scenario === "reason not saved") {
      // The database refuses exactly one statement: the write of the replacement's reason on this run.
      // A sequence keeps its value when the statement is rolled back.
      await db.execute(sql.raw(`create sequence reason_refusals;
        create function refuse_reason() returns trigger language plpgsql as $$ begin
          if nextval('reason_refusals') = 1 then raise exception 'reason write refused'; end if; return new; end $$;
        create trigger refuse_reason before update on heartbeat_runs for each row
          when (new.agent_id = '${agentId}' and new.result_json ? 'continuityBreak' and not coalesce(old.result_json, '{}'::jsonb) ? 'continuityBreak')
          execute function refuse_reason();`));
    }
    if (moved) {
      server = "two";
      first = await wake("Check the green parcel.", original);
      expect(first.run.status, first.run.error ?? "second turn").toBe("succeeded");
      skip = 2;
    }
    if (ended) {
      if (ended === "failed") await writeFile(join(root, "declined"), "");
      first = await wake("Check the green parcel.", original);
      await rm(join(root, "declined"), { force: true });
      // The Stop is put in: the turn has run, and its row reads as after a person's Stop.
      if (ended === "cancelled") await db.update(heartbeatRuns).set({ status: ended }).where(eq(heartbeatRuns.id, first.run.id));
      else expect(first.run.status).toBe(ended);
      skip = 2;
    }
    if (scenario.endsWith("written during the refusal")) {
      // The start with the unknown model is still opening. The person puts the model back and writes at once.
      let later = "";
      const putBackLater = scenario.startsWith("model put back later");
      // In a chat the model is chosen for the task, not for its agent.
      const own = scenario.startsWith("the task's own model");
      const choose = (model: string | null) => db.update(issues).set({ assigneeAdapterOverrides: model ? { adapterConfig: { model } } : null }).where(eq(issues.id, issueId));
      if (own) await choose(changed);
      const starting = () => vi.waitFor(async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
        expect(run!.id).not.toBe(first.run.id);
        expect(run!.status).toBe("running");
      }, { timeout: 10_000, interval: 20 });
      await wake(question, own ? original : changed, async () => {
        await starting();
        if (own) await choose(null);
        else if (!putBackLater) await db.update(agents).set({ adapterConfig: config }).where(eq(agents.id, agentId));
        later = await say("And the grey parcel?");
      });
      const settle = async () => { for (let pass = 0; pass < 3; pass++) { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); } };
      await settle();
      if (putBackLater) {
        // With the refused model still set nothing starts by itself. Her next message after the change takes the waiting one along.
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId))).toHaveLength(2);
        await db.update(agents).set({ adapterConfig: config }).where(eq(agents.id, agentId));
        await say("Any news?");
        await settle();
      }
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)).orderBy(asc(agentWakeupRequests.requestedAt));
      console.info("AFTER", JSON.stringify({ runs: runs.map(run => [run.status, run.errorCode, run.nativeSessionId === first.run.nativeSessionId]),
        wakes: wakes.map(wake => [wake.status, wake.reason, wake.payload?.executionWait ?? null, wake.payload?.commentId === later, Object.keys(wake.payload ?? {})]) }));
      expect(runs.map(run => [run.status, run.errorCode])).toEqual([["succeeded", null], ["failed", "native_provider_model_rejected"], ["succeeded", null]]);
      expect(runs[2]!.nativeSessionId).toBe(first.run.nativeSessionId);
      expect(queuedCommentIdsFromRunContext(runs[2]!.contextSnapshot)).toContain(later);
      return;
    }
    const second = await wake(question, changed);
    if (scenario === "reason not saved") {
      const observed = await frames();
      const [counter] = await db.execute<{ n: string }>(sql`select last_value::text as n from reason_refusals where is_called`);
      await db.execute(sql.raw("drop trigger refuse_reason on heartbeat_runs; drop function refuse_reason(); drop sequence reason_refusals;"));
      expect(counter?.n).toBe("1");
      expect.soft(spans).toHaveLength(1);
      expect.soft(second.run.status, second.run.error ?? "replacement turn").toBe("succeeded");
      expect.soft(observed.slice(2)).toMatchObject([{ method: "thread/resume", thread, refused: true },
        { method: "thread/start" }, { method: "turn/start", messages: 1 }]);
      expect(observed[3]?.thread).not.toBe(thread);
      expect(observed[4]?.thread).toBe(observed[3]?.thread);
      expect(second.run.resultJson?.continuityBreak).toBeUndefined();
      return;
    }
    if (["missing", "authentication", "quota_exhausted"].includes(scenario)) {
      const observed = await frames();
      expect(observed.slice(2)).toMatchObject([{ method: "thread/resume", thread, refused: true },
        { method: "thread/start" }, { method: "turn/start" }]);
      expect(observed[4].thread).not.toBe(thread);
      expect(second.run.status).toBe("succeeded");
      expect(second.run.resultJson?.continuityBreak).toMatchObject({ reason: "provider_session_replaced_after_resume_failure" });
      return;
    }
    if (["policy", "started"].includes(scenario)) {
      expect((await frames()).slice(2)).toMatchObject([{ method: "thread/resume", thread }, { method: "turn/start", thread }]);
      expect(second.run.status).toBe("failed");
      expect(second.run.runnerProfileJson?.failedBeforeProviderTurn).toBeUndefined();
      if (scenario === "policy") expect(second.run.resultJson?.finalizationReasonCode).toBe("provider_policy_refusal");
      else expect(second.run.errorCode).toBe("native_provider_model_rejected");
      return;
    }
    expect.soft(second.run.status).toBe("failed");
    expect.soft(second.run.errorCode).toBe("native_provider_model_rejected");
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const card = await taskInterruptionPresentation(db, task!);
    console.info("CARD", JSON.stringify({ scenario, userAction: card?.userAction, rejectedModel: card?.rejectedModel }));
    expect.soft(card).toMatchObject({ state: "waiting_for_user", userAction: "choose_model", rejectedModel: changed });
    expect.soft(second.pointer?.lastRunId).toBe(first.run.id);
    expect.soft(second.run.nativeSessionId).toBe(first.run.nativeSessionId);
    expect(await frames()).toMatchObject([{ method: moved || ended ? "thread/resume" : "thread/start", thread }, { method: "turn/start", thread },
      { method: "thread/resume", thread, refused: true }]);
    expect.soft(second.run.runnerProfileJson?.failedBeforeProviderTurn).toMatchObject({ proof: { noProviderTurn: true } });
    if (scenario === "reset") {
      expect((await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }))?.clearedTaskSessions).toBe(1);
      await wake("Start over.", original);
      const reset = (await frames())[3];
      expect(reset.method).toBe("thread/start");
      expect(reset.thread).not.toBe(thread);
      return;
    }
    refusedRunId = second.run.id;
    if (scenario === "successor pack") await writePack(root, "second", [original, changed], scenario);
    server = "one";
    const third = await wake("Check the red parcel.", scenario === "successor pack" ? changed : original);
    expect.soft(third.run.status, third.run.error ?? "next turn").toBe("succeeded");
    expect(third.run.nativeSessionId).toBe(first.run.nativeSessionId);
    expect(third.pointer?.lastRunId).toBe(third.run.id);
    expect((await frames()).slice(3)).toMatchObject([{ method: "thread/resume", thread, refused: false,
      pack: scenario === "successor pack" ? "second" : "first" }, { method: "turn/start", thread, messages: 1 }]);
    // Each turn resumes the conversation as the last answered turn left it, and nothing older.
    const line = (run: typeof first.run) => ({ thread, supervisor: run.id,
      cursor: unrecorded && run === first.run ? "0" : (run.runnerProfileJson?.sessionCheckpoint as { cursor?: string }).cursor });
    if (warm) expect.soft(resumed.at(-1)).toEqual(line(first.run));
    const fourth = await wake("Anything else?", original);
    if (warm) expect.soft(resumed.at(-1)).toEqual(line(third.run));
    expect(fourth.run.status).toBe("succeeded");
    expect((await frames()).slice(5)).toMatchObject([{ method: "thread/resume", thread }, { method: "turn/start", thread, messages: 0 }]);
  }, 120_000);
});
