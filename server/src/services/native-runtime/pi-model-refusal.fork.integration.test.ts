import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, environments, environmentLeases, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { heartbeatService } from "../heartbeat.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { migrateRunnerdStateRootForExecution, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeRunnerCheckpointRegistration, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const question = "Check the violet parcel.";
const original = "example/first";
const changed = "example/second";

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
const failTurn = ["policy", "started"].includes(scenario) && require("node:fs").existsSync(__dirname + "/frames");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", __dirname + "/provider.json",
  ...(failTurn ? ["--fail-turn-immediately"] : ["--terminal-result-file", __dirname + "/reply"]), "--durable-turn-ids"], {stdio:["pipe","pipe","inherit"]});
const send = frame => process.stdout.write(JSON.stringify(frame)+"\\n");
const record = data => appendFileSync(__dirname + "/frames", JSON.stringify(data)+"\\n");
let thread;
createInterface({input:child.stdout}).on("line", line => {
  const frame = JSON.parse(line.replaceAll("codex-thread-1", thread));
  if (frame.result?.thread) frame.result.thread.sessionId = thread;
  if (failTurn && frame.method === "turn/completed" && frame.params.turn.status === "failed") {
    const policy = scenario === "policy";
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
      const category = ["authentication", "quota_exhausted"].includes(scenario) ? scenario : "model_unavailable";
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
  realProcessIt.each(["resume only", "unavailable", "same pack", "successor pack", "reset", "missing", "authentication", "quota_exhausted", "policy", "started"])("selects the conversation: %s", async scenario => {
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId);
    await mkdir(root);
    const command = await writePack(root, "first", [original], scenario);
    const environmentLeaseId = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Member", email: owner + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, membershipRole: "owner", status: "active" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const config = { provider: "pi_rpc", model: original, lifecycleMode: "per_turn" };
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: config, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Parcels", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    let directory = "";
    let refusedRunId: string | undefined;
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding;
      const normalizedSessionId = execution.session.normalizedSessionId!;
      const ready = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        if (refusedRunId && ["same pack", "successor pack"].includes(scenario)) {
          // A second controller has only the database journal; the Runner's lifecycle
          // is in the retained workspace. Read the real daemon's bytes through the
          // same shell transport as a resumed sandbox, before the next attachment.
          const prior = refusedRunId;
          refusedRunId = undefined;
          const remoteCwd = join(root, "workspace"), projection = join(root, "controller");
          const state = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
            createHash("sha256").update(normalizedSessionId).digest("hex"), "runner");
          await mkdir(state, { recursive: true });
          await copyFile(join(directory, "runner", "runner-state.json"), join(state, "runner-state.json"));
          await mkdir(projection);
          const priorStateDirectory = process.env.PAPERCLIP_RUNNER_STATE_DIR;
          const environmentId = randomUUID(), providerLeaseId = randomUUID(), leaseId = randomUUID();
          await db.insert(environments).values({ id: environmentId, name: "Retained " + environmentId, driver: "sandbox" });
          await db.insert(environmentLeases).values([prior, runId].map(id => ({
            id: id === prior ? randomUUID() : leaseId, companyId, issueId, environmentId, heartbeatRunId: id,
            status: id === prior ? "released" : "active", provider: "boat", providerLeaseId,
            leasePolicy: "reuse_by_environment", metadata: { remoteCwd },
          })));
          const target: AdapterSandboxExecutionTarget = {
            kind: "remote", transport: "sandbox", providerKey: "boat", environmentId, leaseId, remoteCwd,
            sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
            runner: { async execute({ command, args, timeoutMs }) {
              const startedAt = new Date().toISOString();
              const result = spawnSync(command, args ?? [], { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
              if (result.error) throw result.error;
              return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal,
                timedOut: false, stdout: result.stdout, stderr: result.stderr };
            } },
          };
          try {
            process.env.PAPERCLIP_RUNNER_STATE_DIR = projection;
            await migrateRunnerdStateRootForExecution({ db, execution, runnerExecutionTarget: target,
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
          directory = recovery?.persistedSession || !transports.length ? scopedRunnerdStateRoot(execution) : join(root, runId);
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
          const result = await (await ready).recoverSession!(snapshot, options);
          console.info("REC", JSON.stringify({ policy: snapshot.providerRecoveryPolicy, recovered: result.recovered, category: result.providerFailure?.category }));
          return result;
        } };
    } });
    const frames = async () => (await readFile(join(root, "frames"), "utf8")).trim().split("\n").map(line => JSON.parse(line));
    async function wake(body: string, model: string) {
      await db.update(agents).set({ adapterConfig: { ...config, model } }).where(eq(agents.id, agentId));
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const closes = await Promise.allSettled(transports.splice(0).map(bundle => bundle.transport.close()));
      expect.soft(closes.filter(close => close.status === "rejected")).toHaveLength(0);
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
      const run = runs.at(-1)!;
      // Local Runner, DB journal: restore its actual projection for the next cold rotation.
      const saved = await restoreNativeRunnerCheckpoint(db, { companyId, issueId, runId: run.id }, directory);
      const commands = [...saved?.records ?? []].filter(([key]) => key.startsWith("command:")).map(([, data]) => {
        const c = JSON.parse(data);
        return [c.type, c.status];
      });
      console.info("LEDGER", JSON.stringify({ commands, lifecycle: JSON.parse(await readFile(join(directory, "runner", "runner-state.json"), "utf8")).lifecycle }));
      const [pointer] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      console.info("OBS", JSON.stringify({ scenario, n: runs.length, id: run.id, status: run.status, code: run.errorCode,
        error: run.error?.slice(0,350), proof: run.runnerProfileJson?.failedBeforeProviderTurn, writer: pointer?.lastRunId,
        session: run.nativeSessionId, frames: await frames().catch(() => []) }));
      return { run, pointer };
    }
    const first = await wake("Check the blue parcel.", original);
    expect(first.run.status, first.run.error ?? "first turn").toBe("succeeded");
    const thread = (await frames())[0].thread;
    expect(thread).toBeTruthy();
    const second = await wake(question, changed);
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
    expect(await frames()).toMatchObject([{ method: "thread/start", thread }, { method: "turn/start", thread },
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
    const third = await wake("Check the red parcel.", scenario === "successor pack" ? changed : original);
    expect.soft(third.run.status, third.run.error ?? "next turn").toBe("succeeded");
    expect(third.run.nativeSessionId).toBe(first.run.nativeSessionId);
    expect(third.pointer?.lastRunId).toBe(third.run.id);
    expect((await frames()).slice(3)).toMatchObject([{ method: "thread/resume", thread, refused: false,
      pack: scenario === "successor pack" ? "second" : "first" }, { method: "turn/start", thread, messages: 1 }]);
    const fourth = await wake("Anything else?", original);
    expect(fourth.run.status).toBe("succeeded");
    expect((await frames()).slice(5)).toMatchObject([{ method: "thread/resume", thread }, { method: "turn/start", thread, messages: 0 }]);
  }, 120_000);
});
