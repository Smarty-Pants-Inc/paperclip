import { randomUUID } from "node:crypto";
import fsSync from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, environments, executionWorkspaces, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig } from "@paperclipai/adapter-utils/ssh";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import * as storageModule from "../storage/index.js";
import * as runLogModule from "./run-log-store.js";
import { objectLogFixture } from "./heartbeat/__tests__/object-log-fixture.js";
import { getServerAdapter } from "../adapters/index.js";
import { aiConnectionService } from "./ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "./environment-config.js";
import { secretService } from "./secrets.js";
import { heartbeatService } from "./heartbeat.js";
import { readRemoteWorkspaceAuthority } from "./remote-workspaces.js";
import { sshWorkspaceTestsSupported, useSshWorkspaceFixture } from "./__tests__/ssh-remote-workspace-fixture.js";

/**
 * A real SSH host whose temp folder is read-only but whose private runner state
 * root is writable. Initial remote workspace capture must not depend on the
 * host's temp folder: it has the workspace's runner state root available.
 */
describe.skipIf(!sshWorkspaceTestsSupported)("remote workspace snapshots with a read-only host temp folder", () => {
  const fixture = useSshWorkspaceFixture("remote-workspace-unwritable-temp-", {
    sshdSetEnv: root => {
      const runnerStateRoot = path.join(root, "runner-state");
      const home = path.join(runnerStateRoot, "home");
      const tmp = path.join(root, "ssh-tmp");
      fsSync.mkdirSync(home, { recursive: true, mode: 0o700 });
      fsSync.mkdirSync(tmp, { recursive: true, mode: 0o755 });
      return { HOME: home, TMPDIR: tmp, TMP: tmp, TEMP: tmp };
    },
  });

  async function startRun(label: string) {
    const { root, db } = fixture;
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", `synthetic-unwritable-temp-${label}`);
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, `objects-${label}`))), provider: "s3" as const };
    vi.spyOn(storageModule, "getStorageService").mockReturnValue(storage);
    vi.spyOn(runLogModule, "getRunLogStore").mockReturnValue(objectLogFixture());
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `temp-user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Read-only temp", issuePrefix: label === "control" ? "UTMPC" : "UTMPR", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const account = await aiConnectionService(db).save(companyId, userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Selected test account", apiKey: "synthetic-selected-ssh-key", agentIds: [], allAgents: true }, "synthetic-selected-ssh-key");
    const command = path.join(root, `agent-${label}`);
    await fs.writeFile(command, `#!${process.execPath}
if (process.argv.includes('--version')) { console.log('0.114.0'); process.exit(0); }
if (process.env.OPENAI_API_KEY !== 'synthetic-selected-ssh-key') process.exit(91);
require('fs').writeFileSync('hello_world.txt', 'Hello World\\n');
const emit = item => console.log(JSON.stringify(item));
emit({type:'thread.started',thread_id:'12345678-1234-4abc-9def-123456789012'});
emit({type:'item.completed',item:{type:'agent_message',text:'Created hello_world.txt'}});
emit({type:'turn.completed',usage:{input_tokens:1,output_tokens:1}});
`, { mode: 0o700 });
    const config = await buildSshEnvLabFixtureConfig(fixture.sshd!);
    const storedConfig = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: `Read-only temp SSH ${label}`,
      driver: "ssh", secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    const [environment] = await db.insert(environments).values({ driver: "ssh", name: `Read-only temp SSH ${label}`, config: storedConfig }).returning();
    await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment: { id: environment.id, driver: "ssh", config: storedConfig } }));
    const adapterConfig = { command, engine: "cli", model: "gpt-5.4-mini", timeoutSec: 20 };
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "idle",
      defaultEnvironmentId: environment.id, adapterConfig,
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Create hello_world.txt", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    const adapter = getServerAdapter("codex_local"), execute = adapter.execute;
    const executing = vi.spyOn(adapter, "execute").mockImplementation(async input => {
      const result = await execute(input);
      // The synthetic provider stands in for the final task update too.
      if (result.exitCode === 0) await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
      return result;
    });
    const heartbeat = heartbeatService(db);
    try {
      const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId } });
      await heartbeat.drainActiveRunExecutions();
      const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, companyId));
      const authority = workspace ? readRemoteWorkspaceAuthority(workspace.metadata) : null;
      return { db, companyId, issueId, runId: run!.id, finished: finished!, comments, authority };
    } finally {
      await heartbeat.drainActiveRunExecutions();
      executing.mockRestore();
    }
  }

  it("CONTROL: a writable temp folder lets setup and the first snapshot pass", async () => {
    const result = await startRun("control");
    expect(result.finished).toMatchObject({ status: "succeeded", errorCode: null });
    const authority = result.finished.runnerProfileJson?.remoteWorkspace as { state: string; remoteCwd: string };
    expect(authority.state).toBe("saved");
    expect(await fs.readFile(path.join(authority.remoteCwd, "hello_world.txt"), "utf8")).toBe("Hello World\n");
  }, 120_000);

  it("RED: a read-only host temp folder still saves the first snapshot from the writable runner state root", async () => {
    const tmp = path.join(fixture.root, "ssh-tmp");
    await fs.chmod(tmp, 0o555);
    let result: Awaited<ReturnType<typeof startRun>>;
    try {
      result = await startRun("red");
    } finally {
      await fs.chmod(tmp, 0o755);
    }
    const remoteCwd = result.authority?.location?.remoteCwd;
    expect(remoteCwd).toBeTruthy();
    // The workspace's runner state root under the same tree is still writable.
    const runnerStateRoot = path.join(remoteCwd!, ".paperclip-runtime", "paperclip-runner");
    await fs.mkdir(runnerStateRoot, { recursive: true });
    const probe = path.join(runnerStateRoot, "write-probe");
    await fs.writeFile(probe, "writable\n");
    expect(await fs.readFile(probe, "utf8")).toBe("writable\n");
    if (result.finished.status !== "succeeded") {
      const card = result.comments.find(comment => comment.presentation?.kind === "system_notice");
      throw new Error(`setup failed before the first snapshot: errorCode=${result.finished.errorCode}; error=${result.finished.error}; `
        + `card=${card ? `${card.presentation?.title ?? "untitled"}: ${card.body}` : "none"}`);
    }
    expect(result.finished).toMatchObject({ status: "succeeded", errorCode: null });
    expect(result.finished.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "saved" });
    expect(await fs.readFile(path.join(remoteCwd!, "hello_world.txt"), "utf8")).toBe("Hello World\n");
  }, 120_000);
});
