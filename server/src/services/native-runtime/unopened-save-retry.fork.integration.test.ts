// Fork: a start can't get the task's saved folder from the store, and a person presses Retry. Real queue, worker, PostgreSQL, store client, executor, Runner and Git.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { desc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect } from "vitest";
import { agents, agentTaskSessions, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";

describeEmbeddedPostgres("a start that can't open the task's saved folder, and then Retry", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture, { workspaceSnapshots: true });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string;
  beforeAll(async () => { directory = await mkdtemp(join(tmpdir(), "unopened-save-")); });
  afterAll(() => rm(directory, { recursive: true, force: true }));
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { await t?.close(); });

  const workspace = async () => {
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    return (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, issue!.executionWorkspaceId!)))[0]!;
  };
  const saveOf = async () => {
    const { snapshotId } = (await workspace()).metadata!.remoteWorkspace as { snapshotId: string };
    return (await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, snapshotId)))[0]!;
  };
  const folder = async () => {
    const { id, providerRef } = await workspace();
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.executionWorkspaceId, id)).orderBy(desc(environmentLeases.acquiredAt));
    return t.boxes.get(leases.find(lease => t.boxes.has(lease.providerLeaseId!))!.providerLeaseId!)!.outside(providerRef!);
  };
  const objectUrl = (key: string) => `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!}/maintenance-test/${key.split("/").map(encodeURIComponent).join("/")}`;
  async function press() {
    const failed = (await t.runs()).at(-1)!, app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    await t.drain();
    return response;
  }
  /** Two finished turns, the newest whole save gone from the store, no sandbox left, and a start that failed for it. */
  async function unopened() {
    await t.say("Check March."); await t.drain();
    await writeFile(join(await folder(), "draft.txt"), "never committed\n");
    await t.say("Check May."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    const save = await saveOf(), workspaceId = (await workspace()).id, url = objectUrl(save.objectKey!), bytes = Buffer.from(await (await fetch(url)).arrayBuffer());
    expect((await fetch(url, { method: "DELETE" })).status).toBe(204);
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    expect(t.boxes.size).toBe(0);
    await t.say("Check June."); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    return { save, workspaceId, back: async () => expect((await fetch(url, { method: "PUT", body: bytes })).status).toBe(200) };
  }
  /** What became of the press, in one object, so that a failure shows all of it. */
  async function outcome(before: string) {
    const run = (await t.runs()).at(-1)!, said = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    return { status: run.status, code: run.errorCode, ownFolder: (await workspace()).id === before, turns: (await t.turns()).length,
      draft: await folder().then(root => readFile(join(root, "draft.txt"), "utf8")).catch(() => "no such file"),
      notices: said.filter(comment => comment.authorType === "system").map(comment => (comment.presentation as { title?: string } | null)?.title ?? comment.body.slice(0, 80)) };
  }

  boxIt("goes on in the task's own folder with its files once the store has the save again", async () => {
    const before = await unopened(); await before.back();
    expect((await press()).status).toBe(202);
    expect(await outcome(before.workspaceId)).toMatchObject({ status: "succeeded", ownFolder: true, draft: "never committed\n" });
  }, 280_000);

  boxIt("goes on there for a new message too, which doesn't wait behind the failed start", async () => {
    const before = await unopened(); await before.back();
    await t.say("Check July."); await t.drain();
    expect(await outcome(before.workspaceId)).toMatchObject({ status: "succeeded", ownFolder: true, draft: "never committed\n" });
  }, 280_000);

  // The sandbox was lost before a conversation was saved from it. Each start in the old folder asks for it again.
  boxIt("begins anew in a new sandbox when the old one is lost and no conversation was saved from it", async () => {
    t.provider.stopsAtRelease = true;
    await t.say("Check March."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded"]);
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'nativeHarnessBackup'` }).where(eq(environmentLeases.companyId, t.companyId));
    await t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, t.companyId));
    const before = (await workspace()).id, lost = [...t.boxes.keys()];
    t.provider.resume = id => lost.includes(id) ? "expired" : undefined;
    await t.say("Check May."); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "setup_failed", error: expect.stringContaining("runner_harness_backup_unavailable") });
    expect((await press()).status).toBe(202);
    expect(await outcome(before)).toMatchObject({ status: "succeeded", ownFolder: false, turns: 2 });
    expect([...t.boxes.keys()].filter(id => !lost.includes(id))).toHaveLength(1);
  }, 280_000);

  boxIt("gets out with the next press also after a Retry that fell there", async () => {
    await t.say("Check March."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    const before = (await workspace()).id;
    await t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, t.companyId));
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    t.provider.before = method => { if (method === "environmentAcquireLease") throw new Error('runner_harness_backup_unavailable: reusable sandbox "box" was confirmed lost, but no complete verified failover backup is available'); };
    await t.say("Check May."); await t.drain();
    await press();
    expect((await t.runs()).map(run => run.errorCode)).toEqual([null, "setup_failed", "setup_failed"]);
    t.provider.before = undefined;
    expect((await press()).status).toBe(202);
    expect(await outcome(before)).toMatchObject({ status: "succeeded", ownFolder: false, turns: 2 });
  }, 280_000);

  boxIt("never lets the agent begin in an empty folder while the save is still missing", async () => {
    const before = await unopened();
    await press();
    expect(await outcome(before.workspaceId)).toMatchObject({ status: "failed", turns: 2 });
  }, 280_000);
});
