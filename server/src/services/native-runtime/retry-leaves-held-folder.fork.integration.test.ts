// Fork: the tasks of a project work in one folder. The server of one of them is gone, and that run holds the folder with files that nobody saves.
// Another task's start waits there for an hour and is refused. Its Retry does not go back to that folder: the agent answers in one of the task's own.
// Real queue, Retry route, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { agents, environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, projects, projectWorkspaces } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../remote-workspace-epoch-abandonment.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const FIRST = "Check April too.", SECOND = "And May, please.", OTHERS = "Another matter.", MINUTE = 60_000;
const REMOTE = "https://git.example.invalid/team/", HELD = "The workspace still has an unfinished writer or save operation.";

describeEmbeddedPostgres("Retry when another run still holds the folder that a project's tasks share", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string;
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "held-folder-"));
    // Git as in a box, only that here the address of the remote leads to a folder.
    await mkdir(join(directory, "bin")); await mkdir(join(directory, "ledger.git"));
    await writeFile(join(directory, "bin/git"), `#!/bin/sh
exec /usr/bin/git -c 'url.file://${directory}/.insteadOf=${REMOTE}' -c protocol.file.allow=always "$@"
`, { mode: 0o755 });
    const git = (...args: string[]) => execFileSync("/usr/bin/git", ["-C", join(directory, "ledger.git"), "-c", "user.name=T", "-c", "user.email=t@example.invalid", ...args]);
    git("init", "--quiet", "--initial-branch=main"); git("commit", "--quiet", "--allow-empty", "-m", "First");
    vi.stubEnv("PATH", `${join(directory, "bin")}:${process.env.PATH}`);
  });
  afterAll(async () => { await rm(directory, { recursive: true, force: true }); });
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { await t?.close(); });

  const last = async () => (await t.runs()).at(-1)!;
  const seen = async () => JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.scheduledRetryReason, run.error?.slice(0, 160)]), null, 1);
  const folder = async () => (await t.db.select({ folder: executionWorkspaces }).from(issues).innerJoin(executionWorkspaces, eq(executionWorkspaces.id, issues.executionWorkspaceId))
    .where(eq(issues.id, t.issueId)))[0]!.folder;
  const settled = async () => {
    await expect.poll(async () => (await t.drain()).some(run => ["queued", "running"].includes(run.status)), { timeout: 2 * MINUTE }).toBe(false);
    return last();
  };
  /** The server starts what it has planned, when it is due. The time in between is skipped. */
  async function goesOn(done: () => Promise<boolean>, minutes: number) {
    for (let passed = 0; passed < minutes && !await done(); passed += 5) {
      await advanceStoredTime(t.db, 5 * MINUTE, { betweenStarts: true });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await settled();
    }
  }
  /** One press of the board's Retry button on the newest run that failed. */
  async function press() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const failed = (await t.runs()).findLast(run => run.status === "failed")!;
    const answer = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(answer.status, JSON.stringify(answer.body)).toBe(202);
    await settled();
  }

  /** The task's first turn is saved in the project's folder. Then another task's run works there, and its server is gone for good. */
  async function heldByAnotherTask() {
    const projectId = randomUUID();
    await t.db.insert(projects).values({ id: projectId, companyId: t.companyId, name: "Ledger", status: "in_progress" });
    const [row] = await t.db.insert(projectWorkspaces).values({ companyId: t.companyId, projectId, name: "ledger", repoUrl: `${REMOTE}ledger.git`, isPrimary: true }).returning();
    await t.db.update(issues).set({ projectId, projectWorkspaceId: row!.id }).where(eq(issues.id, t.issueId));
    await t.worksInFolder();
    await t.wake();
    expect((await settled()).status, await seen()).toBe("succeeded");
    const shared = await folder();
    expect(shared).toMatchObject({ mode: "shared_workspace", projectWorkspaceId: row!.id });
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), neighbour = randomUUID();
    await t.db.insert(issues).values({ id: neighbour, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, projectId, projectWorkspaceId: row!.id, executionWorkspaceId: shared.id,
      executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: task!.executionWorkspaceSettings });
    const server = await t.otherServer();
    await t.endlessTurns(true);
    t.workOn(neighbour);
    void t.say(OTHERS, {}, server.wakeup).catch(() => undefined);
    await expect.poll(() => t.heard(OTHERS), { timeout: MINUTE }).toBe(1);
    const holder = await last();
    server.child.kill("SIGKILL");
    await t.endlessTurns(false);
    t.workOn(t.issueId);
    // Somebody had moved that task's status meanwhile, so nobody takes the run up again.
    await t.db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_interrupted", error: "The server stopped", finishedAt: new Date(),
      controllerLeaseExpiresAt: new Date(Date.now() - MINUTE) }).where(eq(heartbeatRuns.id, holder.id));
    await t.db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, phase: "observed", nextAttemptAt: null }).where(eq(nativeRunFinalizations.runId, holder.id));
    await t.db.update(issues).set({ status: "blocked", executionRunId: null, checkoutRunId: null, executionLockedAt: null }).where(eq(issues.id, neighbour));
    expect((await folder()).metadata!.remoteWorkspace).toMatchObject({ writerRunId: holder.id, dirty: true, snapshotId: expect.any(String) });
    return { shared: await folder(), holder };
  }

  /** Both messages have waited an hour for the folder, and their start is refused. */
  async function refusedAfterAnHour() {
    await t.say(FIRST); await settled();
    await t.say(SECOND);
    expect(await settled(), await seen()).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "workspace_busy" });
    await goesOn(async () => (await last()).status === "failed", 90);
    expect(await last(), await seen()).toMatchObject({ errorCode: "setup_failed", error: HELD });
    expect(await t.heard(FIRST)).toBe(0);
  }

  boxIt.each([["the first press", false], ["the second press, when the start of the first got no sandbox", true]] as const)("answers both messages once at %s", async (_which, twice) => {
    const { shared, holder } = await heldByAnotherTask();
    await refusedAfterAnHour();
    if (twice) {
      t.provider.refuseAcquire = true;
      await press();
      await goesOn(async () => (await last()).status === "failed", 240);
      expect((await last()).status, await seen()).toBe("failed");
      expect((await last()).error, "for a reason of its own").not.toBe(HELD);
      t.provider.refuseAcquire = false;
    }
    await press();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect([await t.heard(FIRST), await t.heard(SECOND)], await seen()).toEqual([1, 1]);
    expect(await folder()).toMatchObject({ mode: "isolated_workspace", sourceIssueId: t.issueId });
    // Nothing of the other run is touched: it still has the folder, and its sandbox with the files.
    const [left] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, shared.id));
    expect(left!.metadata!.remoteWorkspace).toEqual(shared.metadata!.remoteWorkspace);
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, holder.id));
    expect(t.boxes.has(lease!.providerLeaseId!)).toBe(true);
  }, 400_000);

  boxIt("goes on in the shared folder, with its saved files, when the other run has let go before the press", async () => {
    const { shared, holder } = await heldByAnotherTask();
    await refusedAfterAnHour();
    // That run's files are given up: the folder is free at its last save.
    const { epoch, snapshotId, location } = readRemoteWorkspaceAuthority(shared.metadata)!;
    await t.db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: t.companyId, workspaceId: shared.id, runId: holder.id, epoch, snapshotId, location: location! }));
    await press();
    expect((await last()).status, await seen()).toBe("succeeded");
    expect([await t.heard(FIRST), await t.heard(SECOND)], await seen()).toEqual([1, 1]);
    expect((await folder()).id).toBe(shared.id);
    const box = [...t.boxes.values()].at(-1)!, ledger = (await readdir(box.outside("/box"), { recursive: true })).find(name => name.endsWith("ledger.txt"));
    expect((await readFile(join(box.outside("/box"), ledger!), "utf8")).split("\n").filter(Boolean), "the first turn's line from the save, and this turn's").toHaveLength(2);
  }, 400_000);
});
