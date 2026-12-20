/**
 * RED/GREEN black-box test for the stable system-prompt cwd fix.
 *
 * Drives the real Paperclip heartbeat + embedded Postgres + local runtime API +
 * paperclip-runnerd + Pi provider pack against a fake OpenAI-compatible
 * /chat/completions server that records every request body verbatim.
 *
 * Three real runs of one agent:
 *   A1: first wake of task A
 *   B1: first wake of task B
 *   A2: second wake of task A (same Pi session as A1)
 *
 * Assertions:
 *   1. A1 and B1 have a byte-identical whole system message at raw char 4,892
 *      today (the task-scoped workspace path in Pi's <cwd>).
 *   2. A1 and B1 have byte-identical tools.
 *   3. Each run's first user message states its real task directory.
 *   4. A1 vs A2 keep the whole system + first user two-message shared prefix
 *      (16,865 chars in the baseline environment).
 *   5. Pi's `read` tool with a relative path resolves inside each task's own
 *      workspace directory (the fake server asks Pi to read TASK_SENTINEL.txt
 *      before completing the run).
 *
 * Usage:
 *   PAPERCLIP_PI_PACK_ROOT=/path/to/provider-pack \
 *   PAPERCLIP_RUNNER_BINARY=/path/to/paperclip-runnerd \
 *   pnpm --filter @paperclipai/server exec tsx server/scripts/stable-prefix-cwd/run-prefix-test.ts \
 *     --out /path/to/output --provider-pack "$PAPERCLIP_PI_PACK_ROOT" \
 *     --runnerd /opt/paperclip-runner/bin/paperclip-runnerd \
 *     --model paperclip/deepseek-v4.1-flash-1214 --thinking low
 */
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { and, asc, eq } from "drizzle-orm";

function arg(name: string, fallback?: string): string {
  const index = process.argv.indexOf(`--${name}`);
  const value = index >= 0 ? process.argv[index + 1] : undefined;
  if (value === undefined) {
    if (fallback !== undefined) return fallback;
    throw new Error(`Missing required argument --${name}`);
  }
  return value;
}

const scriptDir = dirname(fileURLToPath(import.meta.url));
const outDir = resolve(arg("out", join(scriptDir, "out")));
const packRoot = resolve(arg("provider-pack", process.env.PAPERCLIP_PI_PACK_ROOT ?? ""));
const runnerdBinary = resolve(arg("runnerd", process.env.PAPERCLIP_RUNNER_BINARY ?? "/opt/paperclip-runner/bin/paperclip-runnerd"));
const fakeServerScript = join(scriptDir, "fake-openai-server.mjs");
const model = arg("model", "paperclip/deepseek-v4.1-flash-1214");
const thinking = arg("thinking", "low");

assert.ok(existsSync(join(packRoot, "dist/cli/pi-rpc-command.sh")), `Pi proxy missing under provider pack: ${packRoot}`);
assert.ok(existsSync(join(packRoot, "pi-resources/resources.json")), `Pi resources missing under provider pack: ${packRoot}`);
assert.ok(existsSync(runnerdBinary), `runnerd binary missing: ${runnerdBinary}`);
assert.ok(existsSync(fakeServerScript), `fake server missing: ${fakeServerScript}`);
mkdirSync(outDir, { recursive: true });
const recordingsDir = join(outDir, "recordings");
mkdirSync(recordingsDir, { recursive: true });
const controlFile = join(recordingsDir, "control.json");
const sentinelFile = "TASK_SENTINEL.txt";

const root = await mkdtemp(join(tmpdir(), "prefix-measure-"));
const paperclipHome = join(root, "paperclip-home");
mkdirSync(paperclipHome, { recursive: true });
process.env.PAPERCLIP_HOME = paperclipHome;
process.env.PAPERCLIP_TELEMETRY_ENABLED = "false";
process.env.PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT = "true";

const fakeServer: ChildProcess = spawn(
  process.execPath,
  [
    fakeServerScript,
    "--host",
    "127.0.0.1",
    "--port",
    "0",
    "--recordings",
    recordingsDir,
    "--control-file",
    controlFile,
    "--ready-file",
    join(recordingsDir, "server-ready.json"),
  ],
  { stdio: ["ignore", "pipe", "pipe"] },
);
let fakeServerLog = "";
fakeServer.stdout?.on("data", (chunk) => {
  fakeServerLog += chunk.toString();
});
fakeServer.stderr?.on("data", (chunk) => {
  fakeServerLog += chunk.toString();
});

const readyFile = join(recordingsDir, "server-ready.json");
const readyDeadline = Date.now() + 10_000;
while (!existsSync(readyFile)) {
  if (fakeServer.exitCode !== null) throw new Error(`fake server exited before ready: ${fakeServerLog}`);
  if (Date.now() > readyDeadline) throw new Error(`fake server did not become ready: ${fakeServerLog}`);
  await new Promise((resolveWait) => setTimeout(resolveWait, 50));
}
const serverReady = JSON.parse(readFileSync(readyFile, "utf8")) as {
  baseUrl: string;
  host: string;
  port: number;
};

const {
  agents,
  agentTaskSessions,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
} = await import("@paperclipai/db");
const { startEmbeddedPostgresTestDatabase } = await import("../../src/__tests__/helpers/embedded-postgres.js");
const { createIsolatedTestHome } = await import("../../src/__tests__/helpers/isolated-test-home.js");
const { createNativeSessionBackend, createRunnerdCodexTransport } = await import("../../src/vendor/paperclip-runner/index.js");
const { registerRunnerPrpAuthority, runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } = await import(
  "../../src/realtime/runner-prp-ws.js"
);
const { registerLocalRuntimeApiServer } = await import("../../src/runtime-api.js");
const { heartbeatService } = await import("../../src/services/heartbeat.js");
const { closeIdleWarmNativeSessionsForRestart } = await import("../../src/services/native-runtime/native-session-executor.js");
import type { NativeExecutionInput } from "../../src/vendor/paperclip-runner/index.js";

const isolatedHome = createIsolatedTestHome();
const temporary = await startEmbeddedPostgresTestDatabase("prefix-test-");
const db = createDb(temporary.connectionString);
const runtimeApiServer: Server = createServer();
registerLocalRuntimeApiServer(runtimeApiServer);
await new Promise<void>((resolveListen) => runtimeApiServer.listen(0, "127.0.0.1", resolveListen));
const runtimeApiAddress = runtimeApiServer.address();
if (!runtimeApiAddress || typeof runtimeApiAddress === "string") throw new Error("runtime API listener missing");
process.env.PAPERCLIP_API_URL = `http://127.0.0.1:${runtimeApiAddress.port}`;
setupRunnerPrpWebSocketServer(runtimeApiServer);

const companyId = randomUUID();
const agentId = randomUUID();
const ownerId = randomUUID();
const issueAId = randomUUID();
let issueBId = randomUUID();
while (issueBId[0] === issueAId[0]) issueBId = randomUUID();

let activeTag = "A1";
type RunRecord = {
  tag: string;
  runId: string;
  issueId: string;
  normalizedSessionId: string;
  runnerInstanceId: string | null;
  workspaceCwd: string;
  taskIdentifier: string;
  taskTitle: string;
  providerModel: string;
  completionContractRevision: string;
  wakeReason: string | null;
  wakeSource: string | null;
  wakeTrigger: string | null;
  status: string;
  internalError: string | null;
};
const runRecords: RunRecord[] = [];
const executionLog: Array<Record<string, unknown>> = [];
const transports: Array<ReturnType<typeof createRunnerdCodexTransport>> = [];

function writeControl(finishArguments: unknown, tag: string) {
  const payload = { tag, finishArguments, readPath: sentinelFile };
  const staging = `${controlFile}.${process.pid}.tmp`;
  writeFileSync(staging, JSON.stringify(payload, null, 2));
  renameSync(staging, controlFile);
}

function finishArgumentsFor(execution: NativeExecutionInput, tag: string) {
  const contract = execution.completionContract.contract;
  return {
    schema: "paperclip.run_result.v1",
    reportedWorkDisposition: "done",
    summary: `Stable prefix test run ${tag} completed.`,
    completionClaim: {
      contractRevision: contract.revision,
      objectiveSatisfied: true,
      criteria: contract.criteria.map((criterion) => ({
        criterionId: criterion.id,
        status: "satisfied",
        evidenceRefs: [],
      })),
      remainingWork: [],
    },
    evidence: [],
    verification: [],
    artifacts: [],
    attentionRequests: [],
  };
}

const heartbeat = heartbeatService(db, {
  nativeSessionBackendFactory: (execution, context) => {
    const tag = activeTag;
    const built = (async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
      if (!run) throw new Error(`heartbeat run missing for tag ${tag}`);
      const runnerEnvironment = context?.runnerEnvironment?.() ?? {};
      const environment: NodeJS.ProcessEnv = {
        ...runnerEnvironment,
        PAPERCLIP_AI_PROVIDER_URL: serverReady.baseUrl,
        PAPERCLIP_AI_PROVIDER_PROTOCOL: "chat",
        PAPERCLIP_AI_PROVIDER_KEY: "fixture-key",
      };
      const stateDirectory = join(root, "session-state", execution.session.normalizedSessionId);
      mkdirSync(execution.workspace.cwd, { recursive: true });
      writeFileSync(join(execution.workspace.cwd, sentinelFile), `SENTINEL-${tag}\n`);
      writeControl(finishArgumentsFor(execution, tag), tag);
      executionLog.push({
        tag,
        runId: execution.binding.runId,
        issueId: execution.binding.issueId,
        normalizedSessionId: execution.session.normalizedSessionId,
        workspaceCwd: execution.workspace.cwd,
        task: {
          identifier: execution.task.identifier,
          title: execution.task.title,
          workMode: execution.task.workMode,
        },
        provider: execution.provider,
        environmentKeys: Object.keys(runnerEnvironment).sort(),
        stateDirectory,
        lifecyclePolicy: execution.session.lifecyclePolicy,
        completionContract: {
          revision: execution.completionContract.contract.revision,
          criteria: execution.completionContract.contract.criteria.map((criterion) => criterion.id),
        },
      });
      return createNativeSessionBackend(execution, {
        runnerInstanceId: run.runnerInstanceId ?? undefined,
        codexTransportFactory: (recovery) => {
          const bundle = createRunnerdCodexTransport({
            provider: "pi_rpc",
            piProxyPath: join(packRoot, "dist/cli/pi-rpc-command.sh"),
            piResourcesDirectory: join(packRoot, "pi-resources"),
            piRpcModel: execution.provider.model,
            ...(execution.provider.kind === "pi_rpc" && execution.provider.piRpcThinkingLevel
              ? { piRpcThinkingLevel: execution.provider.piRpcThinkingLevel }
              : {}),
            runnerBinary: runnerdBinary,
            stateDirectory,
            lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession,
            providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            environment,
            prpIdentity: {
              runnerInstanceId: run.runnerInstanceId ?? randomUUID(),
              environmentLeaseId: execution.binding.executionWorkspaceId ?? `lease-${execution.binding.issueId}`,
              runId: execution.binding.runId,
              normalizedSessionId: execution.session.normalizedSessionId,
              turnId: `turn-${execution.binding.runId}`,
              itemId: `item-${execution.binding.runId}`,
            },
            controlPlaneRegistration: (authority) =>
              registerRunnerPrpAuthority({
                companyId,
                runId: execution.binding.runId,
                authority,
              }),
          });
          transports.push(bundle);
          return bundle.transport;
        },
      });
    })();
    return {
      descriptor: async () => (await built).descriptor(),
      openSession: async (sessionInput) => (await built).openSession(sessionInput),
      recoverSession: async (session, options) => (await built).recoverSession!(session, options),
    } as ReturnType<typeof createNativeSessionBackend>;
  },
});

const readRuns = () =>
  db
    .select()
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
    .orderBy(asc(heartbeatRuns.createdAt));

async function drain() {
  await heartbeat.resumeQueuedRuns();
  await heartbeat.drainActiveRunExecutions();
  for (const bundle of transports.splice(0)) await bundle.transport.close();
  return readRuns();
}

async function wake(tag: string, issueId: string, reason: string) {
  activeTag = tag;
  const before = await readRuns();
  const beforeIds = new Set(before.map((run) => run.id));
  await heartbeat.wakeup(agentId, {
    source: "on_demand",
    triggerDetail: "manual",
    reason,
    requestedByActorType: "user",
    requestedByActorId: ownerId,
    payload: { issueId },
    contextSnapshot: { issueId, taskId: issueId, wakeReason: reason },
  });
  const runs = await drain();
  const created = runs.filter((run) => !beforeIds.has(run.id));
  if (created.length !== 1) {
    throw new Error(`expected one run for ${tag}, got ${created.length}: ${JSON.stringify(runs.map((run) => ({ status: run.status, error: run.error })))}`);
  }
  const run = created[0]!;
  const log = executionLog.find((entry) => entry.tag === tag);
  const record: RunRecord = {
    tag,
    runId: run.id,
    issueId,
    normalizedSessionId: String(run.nativeSessionId ?? log?.normalizedSessionId ?? ""),
    runnerInstanceId: run.runnerInstanceId ?? null,
    workspaceCwd: String(log?.workspaceCwd ?? ""),
    taskIdentifier: String((log?.task as { identifier?: string } | undefined)?.identifier ?? ""),
    taskTitle: String((log?.task as { title?: string } | undefined)?.title ?? ""),
    providerModel: String((log?.provider as { model?: string } | undefined)?.model ?? ""),
    completionContractRevision: String((log?.completionContract as { revision?: string } | undefined)?.revision ?? ""),
    wakeReason: (run.contextSnapshot?.wakeReason as string | undefined) ?? null,
    wakeSource: run.invocationSource ?? null,
    wakeTrigger: run.triggerDetail ?? null,
    status: run.status,
    internalError: run.error ? String(run.error) : run.errorCode ? String(run.errorCode) : null,
  };
  runRecords.push(record);
  if (run.status !== "succeeded") {
    throw new Error(`run ${tag} ended with ${run.status}: ${run.error ?? run.errorCode ?? "unknown error"}`);
  }
  return run;
}

function commonChars(a: string, b: string): number {
  const n = Math.min(a.length, b.length);
  let i = 0;
  while (i < n && a.charCodeAt(i) === b.charCodeAt(i)) i += 1;
  return i;
}

function commonMessages(a: Array<unknown>, b: Array<unknown>): number {
  const n = Math.min(a.length, b.length);
  let i = 0;
  while (i < n && JSON.stringify(a[i]) === JSON.stringify(b[i])) i += 1;
  return i;
}

function messageText(message: { content?: unknown }): string {
  if (typeof message.content === "string") return message.content;
  if (Array.isArray(message.content)) {
    return message.content
      .map((part) => (part && typeof part === "object" && "text" in part && typeof part.text === "string" ? part.text : ""))
      .join("");
  }
  return "";
}

function firstRequestFile(tag: string): string {
  const name = `first-${tag}.raw.txt`;
  return join(recordingsDir, name);
}

function allRequestFilesForTag(tag: string): Array<{ seq: number; request: Record<string, any> }> {
  const prefix = recordingsDir;
  const entries = readFileSync(join(recordingsDir, "requests.jsonl"), "utf8")
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as Record<string, any>);
  return entries
    .filter((entry) => entry.tag === tag)
    .sort((a, b) => Number(a.seq) - Number(b.seq))
    .map((entry) => ({ seq: Number(entry.seq), request: entry }));
}

let exitCode = 0;
try {
  await db.insert(authUsers).values({
    id: ownerId,
    name: "Owner",
    email: `${ownerId}@example.test`,
    emailVerified: true,
    createdAt: new Date(),
    updatedAt: new Date(),
  });
  await db.insert(companies).values({
    id: companyId,
    name: "Prefix test",
    issuePrefix: "PFX",
    defaultResponsibleUserId: ownerId,
    requireBoardApprovalForNewAgents: false,
  });
  await db.insert(companyMemberships).values({
    companyId,
    principalId: ownerId,
    principalType: "user",
    status: "active",
    membershipRole: "owner",
  });
  await db.insert(agents).values({
    id: agentId,
    companyId,
    name: "Prefix test agent",
    role: "engineer",
    status: "active",
    adapterType: "paperclip_runner",
    adapterConfig: {
      provider: "pi_rpc",
      model,
      piRpcThinkingLevel: thinking,
      lifecycleMode: "per_turn",
    },
    runtimeConfig: {},
    permissions: {},
  });
  await db.insert(issues).values([
    {
      id: issueAId,
      companyId,
      identifier: "PFX-A",
      title: "Measure cache prefix on task A",
      description: "Task A description for the prefix measurement.",
      status: "in_progress",
      priority: "medium",
      workMode: "standard",
      assigneeAgentId: agentId,
      responsibleUserId: ownerId,
      createdByUserId: ownerId,
    },
    {
      id: issueBId,
      companyId,
      identifier: "PFX-B",
      title: "Measure cache prefix on task B",
      description: "Task B description for the prefix measurement.",
      status: "in_progress",
      priority: "medium",
      workMode: "standard",
      assigneeAgentId: agentId,
      responsibleUserId: ownerId,
      createdByUserId: ownerId,
    },
  ]);

  await wake("A1", issueAId, "manual");
  await wake("B1", issueBId, "manual");

  await db
    .update(issues)
    .set({ status: "in_progress", completedAt: null })
    .where(eq(issues.id, issueAId));
  await wake("A2", issueAId, "manual");

  const finalRuns = await readRuns();
  const finalIssues = await db.select().from(issues).where(eq(issues.companyId, companyId));
  const taskSessions = await db
    .select()
    .from(agentTaskSessions)
    .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId)));
  const wakes = await db
    .select()
    .from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));

  const raw: Record<string, string> = {};
  const body: Record<string, any> = {};
  const requestsByTag: Record<string, Array<{ seq: number; request: Record<string, any> }>> = {};
  for (const tag of ["A1", "B1", "A2"]) {
    raw[tag] = readFileSync(firstRequestFile(tag), "utf8");
    body[tag] = JSON.parse(raw[tag]);
    requestsByTag[tag] = allRequestFilesForTag(tag);
  }
  const recordByTag = Object.fromEntries(runRecords.map((record) => [record.tag, record])) as Record<string, RunRecord>;

  const systemJson = Object.fromEntries(
    ["A1", "B1", "A2"].map((tag) => [tag, JSON.stringify(body[tag].messages[0])]),
  ) as Record<string, string>;
  const toolsJson = Object.fromEntries(
    ["A1", "B1", "A2"].map((tag) => [tag, JSON.stringify(body[tag].tools ?? [])]),
  ) as Record<string, string>;

  const rawCommonA1B1 = commonChars(raw.A1, raw.B1);
  const rawCommonA1A2 = commonChars(raw.A1, raw.A2);
  const systemCommonA1B1 = commonChars(systemJson.A1, systemJson.B1);
  const systemFirstDiffRaw = systemJson.A1 === systemJson.B1 ? null : (() => {
    const startA = raw.A1.indexOf(JSON.stringify(body.A1.messages[0]));
    const startB = raw.B1.indexOf(JSON.stringify(body.B1.messages[0]));
    return startA >= 0 && startB >= 0 && startA === startB ? startA + systemCommonA1B1 : rawCommonA1B1;
  })();

  const cwdSection = (tag: string): string | null => {
    const content = typeof body[tag].messages?.[0]?.content === "string" ? body[tag].messages[0].content : "";
    const match = content.match(/<cwd>\n([^\n]*)\n<\/cwd>/);
    return match ? match[1] : null;
  };

  const expectedTwoMessageChars =
    raw.A1.indexOf('{"role":"system"') +
    JSON.stringify(body.A1.messages[0]).length +
    1 +
    JSON.stringify(body.A1.messages[1]).length;
  const baselineTwoMessageChars = 16865;

  const firstUserStatesTaskDirectory = ["A1", "B1", "A2"].map((tag) => {
    const firstUser = body[tag].messages?.[1];
    const text = firstUser ? messageText(firstUser) : "";
    const workspaceCwd = recordByTag[tag]?.workspaceCwd ?? "";
    return {
      tag,
      workspaceCwd,
      pass: workspaceCwd.length > 0 && text.includes(`"cwd":"${workspaceCwd}"`),
    };
  });

  const fileToolChecks = ["A1", "B1", "A2"].map((tag) => {
    const expectedSentinel = `SENTINEL-${tag}`;
    const seenToolTexts: string[] = [];
    for (const { request } of requestsByTag[tag] ?? []) {
      for (const message of request.body?.messages ?? []) {
        if (message?.role === "tool") seenToolTexts.push(messageText(message));
      }
    }
    return {
      tag,
      expectedSentinel,
      pass: seenToolTexts.some((text) => text.includes(expectedSentinel)),
      toolResultPreview: seenToolTexts.find((text) => text.includes(expectedSentinel))?.slice(0, 120) ?? null,
    };
  });

  const checks = {
    crossTaskWholeSystemMessageIdentical: {
      pass: systemJson.A1 === systemJson.B1,
      commonRawChars: rawCommonA1B1,
      commonSystemJsonChars: systemCommonA1B1,
      firstDifferenceRawChar: rawCommonA1B1,
      systemFirstDifferenceRawChar: systemFirstDiffRaw,
      aCwd: cwdSection("A1"),
      bCwd: cwdSection("B1"),
    },
    crossTaskToolsIdentical: {
      pass: toolsJson.A1 === toolsJson.B1 && toolsJson.A1 === toolsJson.A2,
      toolCount: body.A1.tools?.length ?? 0,
      toolNames: (body.A1.tools ?? []).map((tool: any) => tool.function?.name ?? tool.name),
      toolsJsonChars: toolsJson.A1.length,
    },
    firstUserStatesTaskDirectory: {
      pass: firstUserStatesTaskDirectory.every((entry) => entry.pass),
      entries: firstUserStatesTaskDirectory,
    },
    secondWakeKeepsSharedPrefix: {
      pass:
        commonMessages(body.A1.messages, body.A2.messages) >= 2 &&
        rawCommonA1A2 === expectedTwoMessageChars &&
        rawCommonA1A2 >= baselineTwoMessageChars,
      commonRawChars: rawCommonA1A2,
      expectedTwoMessageChars,
      baselineTwoMessageChars,
      identicalLeadingMessages: commonMessages(body.A1.messages, body.A2.messages),
    },
    fileToolsResolveInTaskDirectory: {
      pass: fileToolChecks.every((entry) => entry.pass),
      entries: fileToolChecks,
    },
  };

  const result = {
    schema: "paperclip.stable-prefix-cwd-test.v1",
    passed: Object.values(checks).every((check) => check.pass === true),
    checks,
    requests: Object.fromEntries(
      ["A1", "B1", "A2"].map((tag) => {
        const first = body[tag];
        const userMessage = first.messages?.[1];
        return [
          tag,
          {
            rawChars: raw[tag].length,
            rawBytes: Buffer.byteLength(raw[tag], "utf8"),
            messageCount: first.messages?.length ?? 0,
            messageRoles: (first.messages ?? []).map((message: any) => message.role),
            toolCount: first.tools?.length ?? 0,
            toolsJsonChars: toolsJson[tag].length,
            systemContentChars: typeof first.messages?.[0]?.content === "string" ? first.messages[0].content.length : 0,
            systemMessageJsonChars: systemJson[tag].length,
            firstUserTextChars: userMessage ? messageText(userMessage).length : 0,
            firstUserMessageJsonChars: userMessage ? JSON.stringify(userMessage).length : 0,
            cwd: cwdSection(tag),
            workspaceCwd: recordByTag[tag]?.workspaceCwd ?? null,
            requestCount: requestsByTag[tag]?.length ?? 0,
          },
        ];
      }),
    ),
    pairs: {
      A1_vs_B1: {
        commonRawChars: rawCommonA1B1,
        commonSystemJsonChars: systemCommonA1B1,
        identicalLeadingMessages: commonMessages(body.A1.messages, body.B1.messages),
        firstDifferenceRawChar: rawCommonA1B1,
        systemFirstDifferenceRawChar: systemFirstDiffRaw,
        aCwd: cwdSection("A1"),
        bCwd: cwdSection("B1"),
      },
      A1_vs_A2: {
        commonRawChars: rawCommonA1A2,
        expectedTwoMessageChars,
        identicalLeadingMessages: commonMessages(body.A1.messages, body.A2.messages),
      },
    },
  };
  writeFileSync(join(outDir, "measurement.json"), JSON.stringify(result, null, 2) + "\n");

  const evidence = {
    schema: "stable-prefix-cwd.evidence.v1",
    createdAt: new Date().toISOString(),
    provider: {
      fakeBaseUrl: serverReady.baseUrl,
      model,
      thinking,
      providerPack: packRoot,
      runnerdBinary,
    },
    runs: runRecords,
    executions: executionLog,
    finalRuns: finalRuns.map((run) => ({
      id: run.id,
      issueId: run.nativeIssueId ?? run.contextSnapshot?.issueId ?? null,
      status: run.status,
      nativeSessionId: run.nativeSessionId ?? null,
      runnerInstanceId: run.runnerInstanceId ?? null,
      error: run.error ?? null,
      errorCode: run.errorCode ?? null,
    })),
    issues: finalIssues.map((issue) => ({
      id: issue.id,
      identifier: issue.identifier,
      title: issue.title,
      status: issue.status,
      completedAt: issue.completedAt,
      executionRunId: issue.executionRunId,
    })),
    taskSessions: taskSessions.map((session) => ({
      taskKey: session.taskKey,
      lastRunId: session.lastRunId,
      sessionDisplayId: session.sessionDisplayId,
    })),
    wakeupRequests: wakes.map((wake) => ({
      id: wake.id,
      reason: wake.reason,
      source: wake.source,
      status: wake.status,
      runId: wake.runId,
    })),
  };
  writeFileSync(join(outDir, "evidence.json"), JSON.stringify(evidence, null, 2) + "\n");
  writeFileSync(
    join(outDir, "summary.json"),
    JSON.stringify(
      {
        passed: result.passed,
        checks,
        runs: runRecords.map((record) => ({
          tag: record.tag,
          status: record.status,
          workspaceCwd: record.workspaceCwd,
          taskIdentifier: record.taskIdentifier,
          normalizedSessionId: record.normalizedSessionId,
          wakeReason: record.wakeReason,
        })),
      },
      null,
      2,
    ) + "\n",
  );
  console.log(JSON.stringify({ passed: result.passed, outDir, checks }, null, 2));
  if (!result.passed) {
    const failed = Object.entries(checks).filter(([, check]) => check.pass !== true);
    const first = failed[0];
    if (first?.[0] === "crossTaskWholeSystemMessageIdentical") {
      const check = checks.crossTaskWholeSystemMessageIdentical;
      throw new Error(
        `A1 vs B1 whole system message differs at raw char ${check.firstDifferenceRawChar} ` +
          `(system JSON char ${check.commonSystemJsonChars}); A1 <cwd> and B1 <cwd> differ`,
      );
    }
    throw new Error(`failed checks: ${failed.map(([name]) => name).join(", ")}`);
  }
} catch (error) {
  exitCode = 1;
  console.error(error instanceof Error ? error.stack ?? error.message : String(error));
  if (executionLog.length) {
    writeFileSync(join(outDir, "partial-executions.json"), JSON.stringify(executionLog, null, 2) + "\n");
  }
  const recordings = existsSync(join(recordingsDir, "requests.jsonl"))
    ? readFileSync(join(recordingsDir, "requests.jsonl"), "utf8")
    : "";
  console.error(`recordings bytes: ${recordings.length}`);
} finally {
  for (const bundle of transports.splice(0)) {
    await bundle.transport.close().catch(() => undefined);
  }
  await closeIdleWarmNativeSessionsForRestart().catch(() => undefined);
  runnerPrpWebSocketInternals.resetForTests();
  await new Promise<void>((resolveClose) => runtimeApiServer.close(() => resolveClose())).catch(() => undefined);
  await temporary.cleanup().catch(() => undefined);
  isolatedHome.cleanup();
  if (fakeServer.exitCode === null) {
    fakeServer.kill("SIGTERM");
    await new Promise<void>((resolveExit) => {
      const timer = setTimeout(() => {
        fakeServer.kill("SIGKILL");
        resolveExit();
      }, 2_000);
      fakeServer.once("exit", () => {
        clearTimeout(timer);
        resolveExit();
      });
    });
  }
  writeFileSync(join(outDir, "fake-server.log"), fakeServerLog);
  await rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }).catch(() => undefined);
}
process.exit(exitCode);
