import { randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentApiKeys, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issues, museAgentBindings, runIdentityContexts,
  userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { environmentService } from "../services/environments.js";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
import { selectHeartbeatEnvironment } from "../services/heartbeat/environment-selection.js";
import { queryExecutionWorkspaceHolder, querySharedWorkspaceHolder } from "../services/heartbeat/retries.js";
import {
  assertExecutionConfigurationCurrent, ConfigurationSupersededFailure, readExecutionConfigurationRows,
} from "../services/heartbeat/execution-configuration-fence.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { refuseOwnComputerRun, refuseOwnComputerStart, refuseOwnComputerWake } from "../modules/external-agents/own-computer.js";
import { startMuseMaintenance } from "../services/muse-maintenance.js";

// No screen exposes the two placement decisions or the readiness worker's log.
// Each case owns a separate company in this file's isolated PostgreSQL server.
describe("a person's computer on a managed-sandbox-only server", () => {
  let server: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    server = await startEmbeddedPostgresTestDatabase("own-computer-placement-");
    db = createDb(server.connectionString);
    await instanceSettingsService(db).updateExperimental({
      enableNativeRunner: true, enableOwnComputer: true, enableManagedSandboxOnly: true,
    });
  }, 600_000);
  afterAll(async () => { await server?.cleanup(); });

  async function connected(ready = true) {
    const userId = randomUUID(), bindingId = randomUUID(), now = new Date();
    await db.insert(authUsers).values({ id: userId, name: "Baker", email: userId + "@example.test", createdAt: now, updatedAt: now });
    const [company] = await db.insert(companies).values({ name: "Bakery", issuePrefix: "BK" + userId.replaceAll("-", "") }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({
      companyId, name: "Baker's Smarty", role: "general", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "own_computer", museBindingId: bindingId, museBindingGeneration: 1 },
    }).returning();
    const agentId = agent!.id;
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" },
    ]);
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
    const [key] = await db.insert(agentApiKeys).values({
      companyId, agentId, responsibleUserId: userId, name: "Computer", keyHash: randomUUID(),
    }).returning();
    await db.insert(museAgentBindings).values({
      id: bindingId, kind: "own_computer", companyId, agentId, apiKeyId: key!.id, operatorId: userId,
      pairedAt: now, receiverContactAt: now, status: ready ? "ready" : "connected", verifiedReplyAt: ready ? now : null,
    });
    return { agent: agent!, userId, bindingId, companyId, agentId, keyId: key!.id };
  }

  it("uses the last move or owner's request at admission, launch and delivery, not other people's comments", async () => {
    const { agent, userId, companyId, agentId } = await connected();
    const [task] = await db.insert(issues).values({ companyId, title: "Bread", assigneeAgentId: agentId }).returning();
    const issueId = task!.id;
    const request = async (actor: string, reason: string, status: string) => db.insert(agentWakeupRequests).values({
      companyId, agentId, payload: { issueId }, source: "automation", reason, status,
      requestedByActorType: "user", requestedByActorId: actor,
    });
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId, source: "automation", reason: "issue_monitor_due", payload: { issueId }, requestedByActorType: "system",
    }).returning();
    const runId = randomUUID(), contextId = randomUUID();
    await db.insert(runIdentityContexts).values({
      id: contextId, companyId, runId, revision: 1, cause: "issue_monitor_due", responsibleUserId: userId, correlationId: randomUUID(),
    });
    const [run] = await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, scopeKind: "issue", issueId, responsibleUserId: userId, wakeupRequestId: wake!.id, activeIdentityContextId: contextId,
    }).returning();
    async function checks() {
      return [
        await refuseOwnComputerWake(db, { agent, issueId, actorId: null, actorType: "system", responsibleUserId: userId, identityCause: null }),
        await refuseOwnComputerStart(db, run!),
        await refuseOwnComputerRun(db, { run: run!, ownerId: userId }),
      ];
    }
    const other = randomUUID();
    await request(other, "issue_assigned", "skipped");
    expect(await checks()).toEqual(Array(3).fill("asked_by_other"));
    await request(userId, "issue_commented", "completed");
    await request(other, "issue_commented", "skipped");
    expect(await checks()).toEqual([null, null, null]);
    await db.insert(activityLog).values({ companyId, actorType: "user", actorId: other, entityType: "issue", entityId: issueId,
      action: "issue.updated", details: { changes: { status: { from: "todo", to: "backlog" } } } });
    expect(await checks()).toEqual(Array(3).fill("asked_by_other"));
    await request(userId, "issue_status_changed", "completed");
    expect(await checks()).toEqual([null, null, null]);
  });

  for (const change of ["key revoked", "switch off", "new generation"] as const) {
    it(`refuses a fresh placement and an already prepared dispatch after: ${change}`, async () => {
      const { agent, userId, bindingId, companyId, agentId, keyId } = await connected();
      const settings = instanceSettingsService(db);
      const select = () => selectHeartbeatEnvironment(db, {
        agent,
        run: { id: randomUUID(), runtimeMode: "native", runnerProfileJson: null, scheduledRetryReason: null, scheduledRetryAttempt: 0 },
        task: {
          issueRef: null, issueContext: null, issueId: null, context: {}, executionProjectId: null,
          workspaceProjectContext: null, boundSourceWorkspace: null, hasSelectedWorkspaceSource: false,
          taskWorkspaceIntent: null, responsibleUserId: userId,
        },
        policy: {
          trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
          requestedExecutionWorkspaceMode: "isolated_workspace", isolatedWorkspacesEnabled: false,
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null,
        },
        config: { config: agent.adapterConfig, sourceWorkspaceConfig: {}, issueAssigneeOverrides: null },
        services: {
          executionWorkspacesSvc: executionWorkspaceService(db), environmentsSvc: environmentService(db), instanceSettings: settings,
          findSharedWorkspaceHolder: input => querySharedWorkspaceHolder(db, input),
          findExecutionWorkspaceHolder: input => queryExecutionWorkspaceHolder(db, input),
        },
      });
      const selection = await select();
      expect(selection.environmentSelectionSnapshot?.ownComputer).toMatchObject({ bindingId, bindingGeneration: 1 });
      const snapshot = await readExecutionConfigurationRows(db, {
        companyId, environmentId: selection.selectedEnvironmentId, projectId: null,
        environmentSelection: selection.environmentSelectionSnapshot,
        plainSources: { agentId, agentEnv: null, agentDefaultEnvironmentId: null, issue: null, liveRoutine: null },
      });
      const dispatch = () => db.transaction(tx => assertExecutionConfigurationCurrent(tx as unknown as Db, snapshot, [], 0));
      await dispatch();
      try {
        if (change === "key revoked") {
          await db.update(agentApiKeys).set({ revokedAt: new Date() }).where(and(eq(agentApiKeys.companyId, companyId), eq(agentApiKeys.id, keyId)));
        } else if (change === "switch off") {
          await settings.updateExperimental({ enableOwnComputer: false });
        } else {
          await db.update(museAgentBindings).set({ generation: 2 }).where(and(eq(museAgentBindings.companyId, companyId), eq(museAgentBindings.id, bindingId)));
        }
        await expect(select()).rejects.toThrow(/managed sandbox only/);
        await expect(dispatch()).rejects.toBeInstanceOf(ConfigurationSupersededFailure);
      } finally {
        if (change === "switch off") await settings.updateExperimental({ enableOwnComputer: true });
      }
    });
  }

  it("logs only the binding and reason when sending the readiness check fails", async () => {
    const { bindingId } = await connected(false);
    // Make PostgreSQL reject the real challenge. Observe Pino's serialized output,
    // not a stub of the worker, database, broker or logger.
    await db.execute(sql`alter table muse_mailbox_items add constraint reject_readiness_for_test
      check (kind <> 'readiness_challenge')`);
    const warnings: Record<string, unknown>[] = [];
    const output = channel("tracing:pino_asJson:end");
    const observe = (event: unknown) => {
      const line = (event as { result?: string }).result;
      if (!line) return;
      const entry = JSON.parse(line);
      if (entry.bindingId === bindingId && entry.level === 40) warnings.push(entry);
    };
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    output.subscribe(observe);
    const stop = startMuseMaintenance(db, coordinator);
    try {
      await stop.ready;
      expect(errors).toHaveLength(1);
      expect(warnings).toHaveLength(1);
      const { pid, hostname, time, ...warning } = warnings[0]!;
      expect(warning).toEqual({
        level: 40, bindingId, reason: "readiness_check_failed", msg: "Connection check could not be sent; will retry.",
      });
    } finally {
      output.unsubscribe(observe);
      await coordinator.stop();
      await stop();
    }
  });
});
