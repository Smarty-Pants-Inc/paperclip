import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { agents, authUsers, companyMemberships, companySecretBindings, companySecrets, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues } from "@paperclipai/db";
import { describe, expect, it } from "vitest";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

type Launch = { runId: string; consumedVersion: number | null; latestVersion: number | null };

// A native turn is admitted at the final dispatch lock, then its Runner is launched. On a stopped
// remote box that launch comes seconds after admission (box start, Runner staging). A rotation that
// returns in that window must not reach the box as the old value: the launch either carries the
// current version, or is superseded (the same wake prepared again) before any Runner gets it.
describe.skipIf(!support.supported)("native launch after a secret rotation (fork)", () => {
  const fixture = nativeRestartFixture({});

  function backend(db: ReturnType<typeof createDb>, secretId: string, launches: Launch[], rotate: { pending: boolean; rotatedAfterHandoff: boolean }):
    NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const consumed = async (runId: string) => {
      const [run] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const manifest = (run?.contextSnapshot as Record<string, any> | null)?.paperclipSecrets?.manifest as Array<{ secretId: string; version: number }> | undefined;
      const [secret] = await db.select({ latestVersion: companySecrets.latestVersion }).from(companySecrets).where(eq(companySecrets.id, secretId));
      return { consumedVersion: manifest?.find(entry => entry.secretId === secretId)?.version ?? null, latestVersion: secret?.latestVersion ?? null };
    };
    const launch = async (runId: string) => {
      launches.push({ runId, ...await consumed(runId) });
      throw new Error("fixture Runner launch recorded");
    };
    return execution => ({
      descriptor: async () => {
        // The window a cold box opens: the run is already handed off at the final lock, its Runner not yet launched.
        if (rotate.pending) {
          const [run] = await db.select({ usageJson: heartbeatRuns.usageJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
          if ((run?.usageJson as Record<string, any> | null)?.budgetDispatch?.handedOffAt) {
            rotate.pending = false;
            await secretService(db).rotate(secretId, { value: "deploy-token-after-rotation-9876543210" });
            rotate.rotatedAfterHandoff = true;
          }
        }
        return { kind: "mock", name: "native-launch-secret-rotation", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async () => launch(execution.binding.runId),
      recoverSession: async () => launch(execution.binding.runId),
    });
  }

  it("a rotation between admission and the Runner launch never launches the old version", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const { companyId, agentId } = fixture.current;
    const secret = await secretService(db).create(companyId, { name: `DEPLOY_TOKEN_${randomUUID().slice(0, 8)}`, provider: "local_encrypted",
      value: "deploy-token-before-rotation-0123456789" });
    const launches: Launch[] = [];
    const rotate = { pending: true, rotatedAfterHandoff: false };
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend(db, secret.id, launches, rotate) });
    try {
      const userId = randomUUID();
      await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
      await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex",
        env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id } } } }).where(eq(agents.id, agentId));
      await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId,
        configPath: "env.DEPLOY_TOKEN" });
      await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
      const [issue] = await db.insert(issues).values({ companyId, title: "Rotate while the box starts", status: "in_progress",
        assigneeAgentId: agentId, responsibleUserId: userId }).returning();
      const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "user", authorUserId: userId,
        body: "Print the token hash." }).returning();
      const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, manualUserWake: true,
        payload: { issueId: issue!.id, commentId: message!.id },
        contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id } });
      expect(run).not.toBeNull();
      await waitForCondition("the run to settle", async () => {
        await heartbeat.drainActiveRunExecutions();
        const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        return !["queued", "running", "scheduled_retry"].includes(current?.status ?? "") && heartbeat.getTaskDrainStatus().quiescent;
      }, 60_000);
      expect(rotate.rotatedAfterHandoff).toBe(true);
      const ofRun = launches.filter(entry => entry.runId === run!.id);
      // No Runner ever received the version the rotation replaced.
      for (const entry of ofRun) expect(entry, JSON.stringify(ofRun)).toMatchObject({ consumedVersion: entry.latestVersion });
      const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run!.id));
      const superseded = events.some(event => (event.payload as Record<string, unknown> | null)?.code === "configuration_superseded");
      // Either the launch carried the current version, or it was superseded and prepared again.
      expect(ofRun.length > 0 || superseded, JSON.stringify(ofRun)).toBe(true);
      if (ofRun[0] && ofRun[0].consumedVersion !== 1) expect(superseded).toBe(true);
    } finally {
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 120_000);
});
