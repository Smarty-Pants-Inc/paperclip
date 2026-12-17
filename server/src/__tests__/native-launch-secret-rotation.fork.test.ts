import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { agents, authUsers, companyMemberships, companySecretBindings, companySecrets, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describe, expect, it } from "vitest";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

type Launch = { runId: string; environment: Readonly<Record<string, string>> };

const OLD_VALUE = "deploy-token-before-rotation-0123456789";
const NEW_VALUE = "deploy-token-after-rotation-9876543210";

// A native turn is admitted at the final dispatch lock, then its Runner is launched. On a stopped
// remote box that launch comes seconds after admission (box start, Runner staging). A rotation that
// returns in that window must not reach the box as the old value: the launch is superseded (the same
// wake prepared again) before any Runner gets it, and the one Runner that launches carries the new value.
describe.skipIf(!support.supported)("native launch after a secret rotation (fork)", () => {
  const fixture = nativeRestartFixture({});

  function backend(db: ReturnType<typeof createDb>, secretId: string, launches: Launch[],
    rotate: { pending: boolean; rotatedAfterHandoff: boolean; afterRotation?: (runId: string) => Promise<void> }):
    NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    return (execution, context) => {
      // The Runner launch: record the environment this Runner is started with, read at the launch itself.
      const launch = async () => {
        launches.push({ runId: execution.binding.runId, environment: { ...context?.runnerEnvironment?.() ?? {} } });
        throw new Error("fixture Runner launch recorded");
      };
      return {
        descriptor: async () => {
          // The window a cold box opens: the run is already handed off at the final lock, its Runner not yet launched.
          if (rotate.pending) {
            const [run] = await db.select({ usageJson: heartbeatRuns.usageJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
            if ((run?.usageJson as Record<string, any> | null)?.budgetDispatch?.handedOffAt) {
              rotate.pending = false;
              await secretService(db).rotate(secretId, { value: NEW_VALUE });
              rotate.rotatedAfterHandoff = true;
              await rotate.afterRotation?.(execution.binding.runId);
            }
          }
          return { kind: "mock", name: "native-launch-secret-rotation", version: "1", capabilities,
            runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
        },
        openSession: launch,
        recoverSession: launch,
      };
    };
  }

  async function startRotatedRun(db: ReturnType<typeof createDb>, launches: Launch[],
    afterRotation?: (runId: string) => Promise<void>) {
    const { companyId, agentId } = fixture.current;
    const secret = await secretService(db).create(companyId, { name: `DEPLOY_TOKEN_${randomUUID().slice(0, 8)}`, provider: "local_encrypted",
      value: OLD_VALUE });
    const rotate = { pending: true, rotatedAfterHandoff: false, afterRotation };
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend(db, secret.id, launches, rotate) });
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex",
      env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id } } } }).where(eq(agents.id, agentId));
    await db.delete(companySecretBindings).where(eq(companySecretBindings.targetId, agentId));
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
    return { heartbeat, run: run!, rotate };
  }

  async function supersedeEvents(db: ReturnType<typeof createDb>, runId: string) {
    const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    return events.filter(event => (event.payload as Record<string, unknown> | null)?.code === "configuration_superseded").length;
  }

  it("a rotation between admission and the Runner launch never launches the old version", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const launches: Launch[] = [];
    let heartbeat: ReturnType<typeof heartbeatService> | undefined;
    try {
      const started = await startRotatedRun(db, launches);
      heartbeat = started.heartbeat;
      const run = started.run;
      await waitForCondition("the run to settle", async () => {
        await heartbeat!.drainActiveRunExecutions();
        const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
        return !["queued", "running", "scheduled_retry"].includes(current?.status ?? "") && heartbeat!.getTaskDrainStatus().quiescent;
      }, 60_000);
      expect(started.rotate.rotatedAfterHandoff).toBe(true);
      // Exactly one Runner launch, and it carries the value the rotation wrote.
      expect(launches.map(entry => ({ runId: entry.runId, token: entry.environment.DEPLOY_TOKEN ?? null }))).toEqual([{ runId: run.id, token: NEW_VALUE }]);
      // The replaced value reaches no Runner, under any name.
      for (const entry of launches) expect(Object.values(entry.environment)).not.toContain(OLD_VALUE);
      // The refused launch was superseded exactly once: the same wake prepared again.
      expect(await supersedeEvents(db, run.id)).toBe(1);
    } finally {
      await heartbeat?.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 120_000);

  // The refused launch gives its coordinator claim back and parks the wake in one owner-checked step. A claim
  // given back on its own would leave the run unowned until the park: restart recovery could take it over
  // there (modelled by a trigger that turns that bare release into a recovery takeover). The loser must then
  // neither park nor write a failure over the run recovery now owns.
  it("a refused launch never leaves its run unowned before the park, and a loser writes no failure", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const launches: Launch[] = [];
    let heartbeat: ReturnType<typeof heartbeatService> | undefined;
    const trigger = `fence_race_takeover_${randomUUID().replaceAll("-", "").slice(0, 8)}`;
    await db.execute(sql.raw(`create table if not exists ${trigger}_log (run_id uuid, released_owner text)`));
    await db.execute(sql.raw(`create or replace function ${trigger}() returns trigger language plpgsql as $$
      begin
        if old.lease_owner is not null and new.lease_owner is null and new.phase = 'observed' and new.result_id is null
          and exists (select 1 from heartbeat_runs where id = new.run_id and status = 'running') then
          insert into ${trigger}_log values (new.run_id, old.lease_owner);
          new.lease_owner := 'restart-recovery-owner';
          new.lease_expires_at := now() + interval '10 minutes';
        end if;
        return new;
      end $$`));
    await db.execute(sql.raw(`create trigger ${trigger} before update on native_run_finalizations for each row execute function ${trigger}()`));
    try {
      const started = await startRotatedRun(db, launches);
      heartbeat = started.heartbeat;
      const run = started.run;
      await waitForCondition("the run to settle or be parked", async () => {
        await heartbeat!.drainActiveRunExecutions();
        const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
        if (current?.status === "running") {
          const [owner] = await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
            .where(eq(nativeRunFinalizations.runId, run.id));
          if (owner?.leaseOwner === "restart-recovery-owner") return heartbeat!.getTaskDrainStatus().quiescent;
        }
        return !["queued", "running", "scheduled_retry"].includes(current?.status ?? "") && heartbeat!.getTaskDrainStatus().quiescent;
      }, 60_000);
      expect(started.rotate.rotatedAfterHandoff).toBe(true);
      const released = await db.execute(sql.raw(`select run_id from ${trigger}_log where run_id = '${run.id}'`));
      // No bare release of the observed, running claim was ever committed before the park.
      expect(Array.from(released as Iterable<unknown>)).toEqual([]);
      const [current] = await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.error, resultJson: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      // The run was never failed for a refused supersession over another owner.
      expect(JSON.stringify(current?.resultJson ?? {})).not.toContain("configuration_supersession_refused");
      expect(await supersedeEvents(db, run.id)).toBe(1);
      expect(launches.map(entry => entry.environment.DEPLOY_TOKEN ?? null)).toEqual([NEW_VALUE]);
    } finally {
      await heartbeat?.drainActiveRunExecutions();
      await db.execute(sql.raw(`drop trigger if exists ${trigger} on native_run_finalizations`));
      await db.execute(sql.raw(`drop function if exists ${trigger}()`));
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 120_000);

  // Recovery took the claim over after the handoff, before the launch was refused: the refused executor lost it.
  it("a refused launch whose claim was taken over detaches without parking or failing the run", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const launches: Launch[] = [];
    let heartbeat: ReturnType<typeof heartbeatService> | undefined;
    let takenOver = false;
    try {
      const started = await startRotatedRun(db, launches, async runId => {
        const taken = await db.update(nativeRunFinalizations).set({ leaseOwner: "restart-recovery-owner",
          leaseExpiresAt: new Date(Date.now() + 10 * 60_000) }).where(eq(nativeRunFinalizations.runId, runId)).returning();
        takenOver = taken.length === 1;
      });
      heartbeat = started.heartbeat;
      const run = started.run;
      await waitForCondition("the refused executor to detach", async () => {
        await heartbeat!.drainActiveRunExecutions();
        return started.rotate.rotatedAfterHandoff && heartbeat!.getTaskDrainStatus().quiescent;
      }, 60_000);
      expect(takenOver).toBe(true);
      const [current] = await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      // The run is left to the controller that owns it (here the fixture's own restart recovery may reclaim the
      // modelled owner, which has no live process): the refused executor neither parked nor failed it.
      expect(current?.status, JSON.stringify(current)).not.toMatch(/^(failed|scheduled_retry|queued)$/);
      expect(current?.errorCode ?? "", JSON.stringify(current)).not.toMatch(/configuration/);
      expect(JSON.stringify(current?.resultJson ?? {})).not.toContain("configuration_supersession_refused");
      expect(await supersedeEvents(db, run.id)).toBe(0);
      expect(launches).toEqual([]);
    } finally {
      await heartbeat?.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 120_000);
});
