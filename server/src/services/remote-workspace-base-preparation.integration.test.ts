import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { and, eq, inArray, like, or } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig } from "@paperclipai/adapter-utils/ssh";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import * as storageModule from "../storage/index.js";
import * as runLogModule from "./run-log-store.js";
import { objectLogFixture } from "./heartbeat/__tests__/object-log-fixture.js";
import { aiConnectionService } from "./ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "./environment-config.js";
import { secretService } from "./secrets.js";
import { heartbeatService } from "./heartbeat.js";
import { sshWorkspaceTestsSupported, useSshWorkspaceFixture } from "./__tests__/ssh-remote-workspace-fixture.js";

/**
 * A base preparation, through the real heartbeat over SSH: the board asks for it on a task, the run prepares the task's
 * workspace and saves it, and ends with no runtime selection and no agent turn, its writer released unchanged. The agent's
 * command is a real program that leaves a mark in the workspace if a turn ever runs.
 */
describe.skipIf(!sshWorkspaceTestsSupported)("a workspace base preparation run, through the real heartbeat over SSH", () => {
  const fixture = useSshWorkspaceFixture("base-preparation-");

  async function setup(key: string) {
    const { root, db } = fixture;
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "synthetic-base-preparation-jwt-secret");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, `objects-${key}`))), provider: "s3" as const };
    vi.spyOn(storageModule, "getStorageService").mockReturnValue(storage);
    vi.spyOn(runLogModule, "getRunLogStore").mockReturnValue(objectLogFixture());
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `base-user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Base preparation", issuePrefix: `BP${key}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const account = await aiConnectionService(db).save(companyId, userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Selected test account", apiKey: "synthetic-selected-ssh-key", agentIds: [], allAgents: true }, "synthetic-selected-ssh-key");
    const command = path.join(root, `agent-${key}`);
    await fs.writeFile(command, `#!${process.execPath}
if (process.argv.includes('--version')) { console.log('2.1.0'); process.exit(0); }
if (process.argv.includes('models')) { console.log('gpt-5.4-mini'); process.exit(0); }
require('fs').writeFileSync('agent-turn.txt', 'an agent turn ran\\n');
const emit = value => console.log(JSON.stringify(value));
emit({type:'thread.started',thread_id:'12345678-1234-4abc-9def-123456789012'});
emit({type:'item.completed',item:{type:'agent_message',text:'Worked'}});
emit({type:'turn.completed',usage:{input_tokens:1,output_tokens:1}});
`, { mode: 0o700 });
    const config = await buildSshEnvLabFixtureConfig(fixture.sshd!);
    const storedConfig = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: `Base SSH ${key}`,
      driver: "ssh", secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    const [environment] = await db.insert(environments).values({ driver: "ssh", name: `Base SSH ${key}`, config: storedConfig }).returning();
    await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment: { id: environment.id, driver: "ssh", config: storedConfig } }));
    await db.insert(agents).values({ id: agentId, companyId, name: "Base worker", adapterType: "codex_local", status: "idle",
      defaultEnvironmentId: environment.id, adapterConfig: { command, engine: "cli", model: "gpt-5.4-mini", timeoutSec: 20 },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Prepare the base", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    return { companyId, agentId, issueId, userId };
  }

  it("RED: a board-asked base preparation prepares and saves the workspace, then ends with no runtime selection and no agent turn", async () => {
    const { db } = fixture;
    const f = await setup("1");
    const heartbeat = heartbeatService(db);
    try {
      const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        requestedByActorType: "user", requestedByActorId: f.userId, workspaceBasePreparation: true,
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } } as Parameters<typeof heartbeat.wakeup>[1]);
      await heartbeat.drainActiveRunExecutions();
      const finished = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]!;
      const [workspace] = await db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, f.companyId),
        eq(executionWorkspaces.sourceIssueId, f.issueId)));
      const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
      const versions = workspace ? await db.select().from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id)) : [];
      const committed = versions.filter(version => version.status === "committed");
      const workStarted = await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.runId, run!.id), or(inArray(heartbeatRunEvents.eventType, ["adapter.invoke", "adapter.progress"]),
          like(heartbeatRunEvents.eventType, "turn.%"), like(heartbeatRunEvents.eventType, "provider.%"),
          like(heartbeatRunEvents.eventType, "native.process_%"))));
      const agentTurn = authority?.location ? await fs.readFile(path.join(authority.location.remoteCwd, "agent-turn.txt"), "utf8")
        .then(() => true, () => false) : null;
      expect({ status: finished.status, error: finished.errorCode, runtimeResolved: finished.runtimeModeResolvedAt !== null,
        process: finished.processPid, workStarted: workStarted.map(event => event.type), agentTurn,
        writer: authority?.writerRunId, dirty: authority?.dirty, kept: committed.map(version => version.generation),
        holds: authority?.snapshotId === committed[0]?.id, result: finished.resultJson?.workspaceBasePreparation }).toEqual({
        status: "succeeded", error: null, runtimeResolved: false, process: null, workStarted: [], agentTurn: false,
        writer: null, dirty: false, kept: [1], holds: true,
        result: { workspaceId: workspace!.id, snapshotId: committed[0]!.id, unchanged: true } });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 90_000);

  it("RED: a base preparation asked for by anyone but a board user is refused, and no run starts", async () => {
    const { db } = fixture;
    const f = await setup("2");
    const heartbeat = heartbeatService(db);
    const refused = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      requestedByActorType: "agent", requestedByActorId: f.agentId, workspaceBasePreparation: true,
      payload: { issueId: f.issueId, workspaceBasePreparation: true }, contextSnapshot: { issueId: f.issueId } } as Parameters<typeof heartbeat.wakeup>[1])
      .then(run => ({ run: run?.id ?? null }), (error: { status?: number }) => ({ status: error.status }));
    await heartbeat.drainActiveRunExecutions();
    expect(refused).toEqual({ status: 403 });
  }, 90_000);
});
