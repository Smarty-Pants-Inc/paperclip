import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { runFailureMessage } from "@paperclipai/shared";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatDatabase } from "../../__tests__/helpers/heartbeat-database.fork.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { nativeSessionFailureSourceCode, nativeSessionFailureDisposition } from "../native-runtime/native-session-executor.js";
import { NativeTurnPromptExceedsCommandBoundError, type NativePromptRefusalCause } from "../native-runtime/native-turn-budget.js";
import type { FailHeartbeatRunInput } from "./run-completion.js";
import { createHeartbeatRunOutput } from "./run-output.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";

describe("heartbeat run completion boundary (fork guards)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let service: ReturnType<typeof heartbeatDatabase>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    home = await mkdtemp(path.join(tmpdir(), "heartbeat-completion-"));
    process.env.PAPERCLIP_HOME = home;
    database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-completion");
    db = createDb(database.connectionString);
    service = heartbeatDatabase(db);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function fixture() {
    const [company] = await db.insert(companies).values({ name: "Completion", issuePrefix: `C${randomUUID().slice(0, 8)}` }).returning();
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Completing agent", adapterType: "process" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: agent.id, source: "on_demand", status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, wakeupRequestId: wake.id,
      status: "running", runtimeMode: "legacy" }).returning();
    const identityRedactor = createAgentIdentityRedactor();
    const signal = new AbortController().signal;
    const common = { runId: run.id, signal, identityRedactor, readFailureReportSecrets: () => identityRedactor.secretSources };
    const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata({
      adapterType: agent.adapterType, effectiveAdapterConfig: agent.adapterConfig, agentRuntimeConfig: agent.runtimeConfig,
      issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
    });
    function fail(err: unknown, target = run) {
      const issueId = target.nativeIssueId;
      const input: FailHeartbeatRunInput = {
        ...common, run: target, agent, err, issueId, issueRef: null, legacyAdapterEntered: target.runtimeMode === "legacy",
        output: createHeartbeatRunOutput(db, { ...common, run: target, issueId, secretKeys: new Set(),
          runLogStore: service.runLogStore, appendRunEvent: service.services.appendRunEvent,
          getCurrentUserRedactionOptions: service.getCurrentUserRedactionOptions }),
        session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null,
          taskKey: issueId, configuredModel: null, sessionConfigMetadata },
        requiredWorkspaceRestoreEvidence: null, goalCheckpointSession: { current: null }, previousSessionDisplayId: null, taskSession: null,
      };
      return service.completion.failRun(input);
    }
    return { companyId, runId: run.id, fail,
      failSetup: (outerErr: unknown) => service.completion.failRunSetup({ ...common, run, outerErr, providerDispatchStarted: false }),
      read: () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)).then(rows => rows[0]!),
    };
  }

  it.each(["matching", "absent", "mismatched"] as const)("scopes failRun coordinator classification to the run company (%s)", async scope => {
    // With a live run we can read the actual classification. Repeat with a cancellation
    // committed after the executor took its snapshot: the same failure must lose that race.
    for (const cancelled of [false, true]) {
      const { companyId, runId, fail, read } = await fixture();
      const [issue] = await db.insert(issues).values({ companyId, title: "Coordinator scope" }).returning();
      const [run] = await db.update(heartbeatRuns).set({
        runtimeMode: "native", nativeIssueId: issue.id, nativePhase: "terminal_failure",
      }).where(eq(heartbeatRuns.id, runId)).returning();
      if (scope !== "absent") {
        await db.insert(nativeRunFinalizations).values({
          companyId, issueId: issue.id, runId, phase: "terminal_failure", failureCode: "native_session_interrupted",
        });
      }
      // Leave the composite FK intact. Only the executor snapshot names another company.
      if (scope === "mismatched") {
        const [other] = await db.insert(companies).values({ name: "Other", issuePrefix: `O${randomUUID().slice(0, 8)}` }).returning();
        run.companyId = other.id;
      }
      if (cancelled) await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await fail(new Error("adapter failed"), run);
      expect(service.deferredPostCommitEffects).toEqual([]);
      expect(await read()).toMatchObject(cancelled ? { status: "cancelled", errorCode: null } : {
        status: "failed", errorCode: scope === "matching" ? "native_session_interrupted" : "adapter_failed",
      });
    }
  });

  it.each(["execution", "setup"] as const)("keeps the named prompt refusal and way out on the %s failed-run page", async phase => {
    const cause: NativePromptRefusalCause = { kind: "newest_message", bytes: 600000, remedies: ["edit_message", "delete_own_message", "new_followup_task"] };
    const f = await fixture(), error = new NativeTurnPromptExceedsCommandBoundError(cause);
    expect(nativeSessionFailureSourceCode(error)).toBe(error.code);
    expect(nativeSessionFailureDisposition(1, new Date(), error.code)).toMatchObject({ phase: "terminal_failure", failureCode: error.code, nextAttemptAt: null });
    if (phase === "setup") await f.failSetup(error);
    else await f.fail(error);
    expect(service.deferredPostCommitEffects).toEqual([]);
    const failed = await f.read();
    expect(failed).toMatchObject({ status: "failed", errorCode: error.code, error: error.message,
      resultJson: { nativeTurnPromptRefusalCause: cause } });
    expect(runFailureMessage(failed)).toMatch(/newest message.*if you wrote it.*new short follow-up task/i);
  });
});
