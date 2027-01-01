// Fork: a task whose saved folder is missing in the store starts all the same, in the same conversation: from the folder's next older
// save, or in a new folder with its repositories; and the person and the agent are told. Real queue, worker, PostgreSQL, store client, executor, Runner and Git.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { asc, desc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import pino from "pino";
import request_ from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { activityLog, agents, companyMemberships, environmentLeases, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, principalPermissionGrants, projects, projectWorkspaces } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { fileResourceRoutes } from "../../routes/file-resources.js";
import { logger } from "../../middleware/logger.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { getStorageService } from "../../storage/index.js";
import { remoteWorkspaceSnapshotRetentionService } from "../remote-workspace-snapshot-retention.js";
import { configureWorkspaceSnapshotArchiveCacheForTests, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, openWorkspaceSnapshotRanges, uploadWorkspaceSnapshot, verifyRetentionSnapshot } from "../remote-workspace-snapshot-storage.js";
import { readRemoteWorkspaceArchiveDirectories } from "../remote-workspace-snapshot-archive.js";
import { createRemoteWorkspaceFiles } from "../remote-workspace-files.js";
import { createSavedWorkspaceLoader } from "../remote-workspaces.js";
import { createSavedWorkspaceArchiveOpener } from "../saved-workspace-archive.js";
import { taskRepositoryRelativePath } from "../execution-workspace-repositories.js";
import { projectRepositoryIdentity } from "../managed-project-checkout-name.js";
import { requestTaskRetry } from "../task-retry.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const exec = promisify(execFile);
const REFUSED = "fatal: Authentication failed for 'the remote'\n", UNREACHABLE = "fatal: unable to access 'the remote': Could not resolve host: the.remote\n";
const REMOTE = "https://git.example.invalid/team/", GITHUB = "https://github.com/example-invalid-team/", WORDS = "Check April too.";

describeEmbeddedPostgres("a task whose saved folder is missing in the store", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string, alone: undefined | (() => Promise<void>);

  /** Between the server and its store. It can answer in the store's place, as an outage does. */
  const store = { endpoint: "", own: "", answer: null as null | ((req: IncomingMessage, res: ServerResponse) => boolean), asked: [] as string[], missed: [] as string[] };
  const keyOf = (req: IncomingMessage) => decodeURIComponent(new URL(req.url!, store.endpoint).pathname.replace(/^\/[^/]+\//, ""));
  /** Keeps which object the store said is not there, once for each answer. */
  const counted = (req: IncomingMessage, status: number) => { if (status === 404) store.missed.push(keyOf(req)); return status; };
  const between = createServer((req, res) => {
    store.asked.push(`${req.method} ${req.url}`);
    if (store.answer?.(req, res)) return;
    const { pathname, searchParams } = new URL(req.url!, store.endpoint);
    if (searchParams.has("versions") || searchParams.has("uploads")) return void listing(searchParams, res);
    const onward = request(`${store.endpoint}${searchParams.has("versionId") ? pathname : req.url}`, { method: req.method, headers: req.headers }, answer => {
      res.writeHead(counted(req, answer.statusCode!), answer.headers); answer.pipe(res);
    });
    onward.on("error", () => res.destroy());
    req.pipe(onward);
  });
  /** What the clean-up of saves asks a store before it deletes: the versions of one object, and uploads that never ended. */
  async function listing(query: URLSearchParams, res: ServerResponse) {
    const key = query.get("prefix")!, there = query.has("versions") && (await fetch(objectUrl(key), { method: "HEAD" })).ok;
    const name = query.has("versions") ? "ListVersionsResult" : "ListMultipartUploadsResult";
    res.writeHead(200, { "content-type": "application/xml" }).end(`<${name} xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${
      there ? `<Version><Key>${key}</Key><VersionId>null</VersionId></Version>` : ""}</${name}>`);
  }
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "missing-saved-folder-"));
    await new Promise<void>(resolve => between.listen(0, "127.0.0.1", resolve));
    store.endpoint = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    store.own = `http://127.0.0.1:${(between.address() as { port: number }).port}`;
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.own);
    // Git as in a box, only that here the address of a remote leads to a folder. A remote named "closed" answers what the test has it say.
    await mkdir(join(directory, "bin")); await mkdir(join(directory, "remotes"));
    await writeFile(join(directory, "bin/git"), `#!/bin/sh
own=/usr/bin/git
for word in "$@"; do case "$word" in
  ${REMOTE}closed*) if [ -e '${directory}/closed' ]; then cat '${directory}/closed' >&2; exit 128; fi;;
esac; done
for word in "$@"; do case "$word" in
  clone) if [ -e '${directory}/hold' ]; then touch '${directory}/held'; while [ -e '${directory}/hold' ]; do sleep 0.1; done; fi;;
esac; done
for word in "$@"; do case "$word" in
  clone|fetch) exec $own -c 'url.file://${directory}/remotes/.insteadOf=${REMOTE}' -c 'url.file://${directory}/remotes/.insteadOf=${GITHUB}' -c protocol.file.allow=always "$@";;
esac; done
exec $own "$@"
`);
    await chmod(join(directory, "bin/git"), 0o755);
    vi.stubEnv("PATH", `${join(directory, "bin")}:${process.env.PATH}`);
  });
  afterAll(async () => {
    await new Promise<void>(resolve => { between.close(() => resolve()); between.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  });
  beforeEach(async () => {
    store.answer = null; store.missed = []; ownFolder = false; projectId = undefined;
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    // Nor do the folders that earlier cases lost count in this one: that was more than an hour ago.
    await t.db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '61 minutes'` }).where(eq(activityLog.action, "workspace.snapshot_missing"));
  });
  /** From here on the task's server shares its work with others: a run starts a moment after it was asked for. */
  async function beside(shared: boolean) {
    if (!shared) return;
    await t.close(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const { drain } = t;
    t.drain = async () => { await expect.poll(async () => (await drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0); return t.runs(); };
  }
  afterEach(async () => { store.answer = null; await alone?.(); alone = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined); await t?.close(); await rm(join(directory, "closed"), { force: true }); });

  const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "user.name=T", "-c", "user.email=t@example.invalid", "-C", cwd, ...args])).stdout.trim();
  async function remote(name: string) {
    const path = join(directory, "remotes", name);
    if (existsSync(path)) return path;
    await mkdir(path);
    await git(path, "init", "--quiet", "--initial-branch=main");
    await writeFile(join(path, "code.txt"), `${name}\n`);
    await git(path, "add", "."); await git(path, "commit", "--quiet", "-m", "First");
    return path;
  }
  /** The task belongs to a project with these repositories. Its tasks share one folder unless `ownFolder` is set. */
  let ownFolder = false, projectId: string | undefined;
  async function withRepositories(...names: string[]) {
    projectId = randomUUID();
    const at = Date.now();
    await t.db.insert(projects).values({ id: projectId, companyId: t.companyId, name: "Ledger", status: "in_progress",
      ...(ownFolder ? { executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace" } } : {}) });
    const rows = [];
    for (const [n, name] of names.entries()) {
      await remote(name);
      const [row] = await t.db.insert(projectWorkspaces).values({ companyId: t.companyId, projectId, name, repoUrl: `${REMOTE}${name}`,
        isPrimary: n === 0, createdAt: new Date(at + n) }).returning();
      rows.push(row!);
    }
    await t.db.update(issues).set({ projectId, projectWorkspaceId: rows[0]!.id }).where(eq(issues.id, t.issueId));
  }

  const workspace = async () => {
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    return (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, issue!.executionWorkspaceId!)))[0]!;
  };
  const authority = async () => (await workspace()).metadata!.remoteWorkspace as { snapshotId: string | null; epoch: number; dirty: boolean };
  const snapshots = async () => t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, t.companyId)).orderBy(asc(executionWorkspaceSnapshots.generation));
  /** The task's folder in the box it had last. */
  const folder = async () => {
    const { id, providerRef } = await workspace();
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.executionWorkspaceId, id)).orderBy(desc(environmentLeases.acquiredAt));
    return t.boxes.get(leases.find(lease => t.boxes.has(lease.providerLeaseId!))!.providerLeaseId!)!.outside(providerRef!);
  };
  const said = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .filter(comment => comment.authorType !== "user").map(comment => comment.body);
  const removeBox = async () => {
    expect(await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).toHaveLength(1);
    expect(t.boxes.size).toBe(0);
  };

  /** Two finished turns: the second one's save has a draft that is nowhere else. Then the box is gone. */
  async function savedAndBoxGone(earlier = 0) {
    await t.say("Check March."); await t.drain();
    await writeFile(join(await folder(), "draft.txt"), "never committed\n");
    await t.say("Check May."); await t.drain();
    const runs = await t.runs();
    expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.error))).toEqual(Array(2 + earlier).fill("succeeded"));
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === runs.at(-1)!.id), { timeout: 15_000 }).toBe(true);
    await t.heartbeat.drainActiveRunExecutions();
    const current = await authority(), saved = (await snapshots()).find(row => row.id === current.snapshotId)!;
    expect(saved.status).toBe("committed"); expect(current.dirty).toBe(false);
    await removeBox();
    return { saved, folder: (await workspace()).providerRef! };
  }
  const objectUrl = (key: string) => `${store.endpoint}/maintenance-test/${key.split("/").map(encodeURIComponent).join("/")}`;
  const kept = new Map<string, Buffer<ArrayBuffer>>();
  const putBack = async ({ saved }: { saved: { objectKey: string | null } }) => {
    expect((await fetch(objectUrl(saved.objectKey!), { method: "PUT", body: kept.get(saved.objectKey!)! })).status).toBe(200);
  };
  async function takeAway(key: string) {
    kept.set(key, Buffer.from(await (await fetch(objectUrl(key))).arrayBuffer()));
    expect((await fetch(objectUrl(key), { method: "DELETE" })).status).toBe(204);
    expect((await fetch(objectUrl(key), { method: "HEAD" })).status).toBe(404);
  }

  type Saved = Awaited<ReturnType<typeof snapshots>>[number];
  const inStore = async (row: Saved) => (await fetch(objectUrl(row.objectKey!), { method: "HEAD" })).status === 200;
  /** The older saves of the same folder that the store has, the newest first. */
  const olderOf = async (saved: Saved) => {
    const rows = (await snapshots()).filter(row => row.executionWorkspaceId === saved.executionWorkspaceId && row.generation < saved.generation && row.objectKey).reverse();
    const there = await Promise.all(rows.map(inStore));
    return rows.filter((_, n) => there[n]);
  };
  /** Every save of the folder is gone. Another folder of the company from before is there: so the store is the right one. */
  async function loseFolder(saved: Saved) {
    for (const row of [saved, ...await olderOf(saved)]) await takeAway(row.objectKey!);
    const { id: _id, ...folder } = (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, saved.executionWorkspaceId)))[0]!;
    const [other] = await t.db.insert(executionWorkspaces).values({ ...folder, metadata: null, sourceIssueId: null, status: "archived" }).returning();
    const id = randomUUID(), objectKey = `${t.companyId}/workspace-snapshots/${other!.id}/${id}/of-another-folder`;
    await t.db.insert(executionWorkspaceSnapshots).values({ ...saved, id, executionWorkspaceId: other!.id, sourceOperationId: randomUUID(), parentSnapshotId: null,
      objectKey, createdAt: new Date(saved.createdAt.getTime() - 60_000) });
    expect((await fetch(objectUrl(objectKey), { method: "PUT", body: "of another folder" })).status).toBe(200);
  }

  /** The server's own periodic work, once for every five minutes that pass. */
  async function serverWorks(passes: number, done: () => Promise<boolean> = async () => false) {
    for (let pass = 0; pass < passes && !await done(); pass++) {
      for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
        const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
          and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
        await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
          sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
      }
      // The order of starts uses the claim clock as well as the run clock.
      await t.db.execute(sql`update native_run_finalizations set created_at = created_at - interval '5 minutes'`);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    }
  }
  /** One press of the board's Retry button on the newest run, or the same request from the task's agent, whom a person allowed it.
   * "goes on without": the button that is named for it, which gives the missing saved files up. */
  async function press(by: "person" | "agent" = "person", what: "tries again" | "goes on without" = "tries again") {
    const failed = (await t.runs()).at(-1)!, app = express();
    if (by === "agent") {
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "agent", principalId: t.agentId, membershipRole: "member", status: "active" }).onConflictDoNothing();
      await t.db.insert(principalPermissionGrants).values({ companyId: t.companyId, principalType: "agent", principalId: t.agentId, permissionKey: "tasks:retry", grantedByUserId: t.owner });
    }
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = by === "agent" ? { type: "agent", agentId: t.agentId, companyId: t.companyId, runId: failed.id, source: "agent_jwt" }
        : { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request_(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID(),
      ...(what === "goes on without" ? { withoutSavedFiles: true } : {}) });
    expect(response.status, JSON.stringify(response.body)).toBe(202);
    await t.drain();
  }
  /** Another agent of the company writes on the task, which wakes its assignee. */
  async function agentSays(body: string) {
    const [colleague] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Colleague", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: colleague!.id, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: colleague!.id, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
  }
  /** What the task's page is told of its missing files. */
  const shown = async () => (await taskInterruptionPresentation(t.db, (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!))?.savedFilesMissing;
  const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;

  const snapshotRequest = (req: IncomingMessage) => req.url!.includes("/workspace-snapshots/") && (req.method === "GET" || req.method === "HEAD");
  const SAYS_MISSING = "The saved files of this task are missing";
  /** Only in the agent's own notice. The person's stands in the task, where the next turn reads it as every message there. */
  const TELLS_AGENT = "You go on in the same conversation, in a new folder with the same path.";
  const heads = async (name: string) => (await git(join(directory, "remotes", name), "rev-parse", "HEAD")).slice(0, 12);

  /** Answered once in the same conversation, in a new folder at the same path, and both were told. */
  async function expectGoesOn(before: Awaited<ReturnType<typeof savedAndBoxGone>>, expected: { fetched: string[]; refused?: string[] }) {
    const runs = await t.runs(), seen = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.error])), opens = await t.opens();
    expect(runs.at(-1)!.status, seen).toBe("succeeded");
    expect(runs.at(-1)!.nativeSessionId, seen).toBe(runs[0]!.nativeSessionId);
    expect(opens[0]!.event).toBe("start");
    expect(opens.slice(1).length, "it was opened again in the new sandbox").toBeGreaterThan(0);
    expect(opens.slice(1), seen).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
    expect(await t.heard(WORDS)).toBe(1);

    expect((await workspace()).providerRef).toBe(before.folder);
    const root = await folder();
    expect(existsSync(join(root, "draft.txt"))).toBe(false);
    const paths = await repositories();
    for (const name of expected.fetched) expect(await git(join(root, paths[name]!), "log", "-1", "--format=%H")).toMatch(new RegExp(`^${await heads(name)}`));
    for (const name of expected.refused ?? []) expect(existsSync(join(root, paths[name]!, ".git"))).toBe(false);

    // The person, once, in the task; the agent, once, in the turn that answers.
    const told = (await said()).filter(text => text.includes(SAYS_MISSING));
    expect(told).toHaveLength(1);
    const words = turns.filter(turn => turn.text!.includes(TELLS_AGENT));
    expect(words).toHaveLength(1);
    expect(words[0]!.text).toContain(WORDS);
    for (const name of expected.fetched) {
      const plain = name.replace(".git", "");
      expect(told[0]).toContain(plain);
      expect(words[0]!.text).toMatch(new RegExp(`${plain} \\([^)]*commit ${await heads(name)}\\)`));
    }
    for (const name of (expected.refused ?? []).map(name => name.replace(".git", ""))) {
      expect(told[0]).toContain(`The repository ${name} isn't in the folder either: access to it was refused.`);
      expect(words[0]!.text).toContain(`${name} refused access`);
    }

    // The old save is as it was, and the new one doesn't come after it.
    const rows = await snapshots(), old = rows.find(row => row.id === before.saved.id)!, now = rows.filter(row => row.executionWorkspaceId === old.executionWorkspaceId).at(-1)!;
    expect(old).toEqual(before.saved);
    const { snapshotId } = await authority();
    expect(snapshotId).not.toBe(old.id);
    expect(now.generation).toBeGreaterThan(old.generation);
    expect(rows.filter(row => row.executionWorkspaceId === old.executionWorkspaceId && row.parentSnapshotId === old.id)).toEqual([]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: old.id, objectKey: old.objectKey }]);
    expect(await recorded(old.id)).toContainEqual(expect.objectContaining({ objectKey: old.objectKey, setAside: true }));
  }
  /** What the task's record says of a missing save: the store's keeper finds it by this key. */
  const recorded = async (snapshotId: string) => (await t.db.select().from(activityLog).where(eq(activityLog.action, "workspace.snapshot_missing")))
    .map(row => row.details!).filter(details => details.snapshotId === snapshotId);
  /** Where each repository of the task belongs in its folder, by its remote's name. */
  const repositories = async (): Promise<Record<string, string>> => {
    const { source } = (await workspace()).metadata!.remoteWorkspace as { source: { repoUrl: string; repositories?: { repoUrl: string; relativePath: string }[] } };
    return Object.fromEntries([[source.repoUrl, "."], ...(source.repositories ?? []).map(({ repoUrl, relativePath }) => [repoUrl, relativePath])]
      .map(([url, path]) => [url!.slice(REMOTE.length), path!]));
  };

  boxIt.each([["a person's message", () => t.say(WORDS)], ["an agent's comment", () => agentSays(WORDS)]])("answers %s once, in the same conversation", async (_, ask) => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    // What others pushed meanwhile comes along: the folder stands where the remotes are now.
    await writeFile(join(directory, "remotes/second.git/later.txt"), `${randomUUID()}\n`);
    await git(join(directory, "remotes/second.git"), "add", "."); await git(join(directory, "remotes/second.git"), "commit", "--quiet", "-m", "Later");
    await loseFolder(before.saved);
    await ask(); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
    expect(await t.runs()).toHaveLength(3);

    // From here on it is an ordinary task. Nobody is told twice, and its next folder comes from its new save.
    await writeFile(join(await folder(), "draft.txt"), "written again\n");
    await t.say("Check June."); await t.drain();
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(Array(5).fill("succeeded"));
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("written again\n");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4]);
    expect((await said()).filter(text => text.includes(SAYS_MISSING))).toHaveLength(1);
    expect((await t.turns()).filter(turn => turn.text!.includes(TELLS_AGENT))).toHaveLength(1);
    // The clean-up of replaced saves, one and two years on: the record of the missing one is kept, also when its object is back.
    let years = 0;
    const storage = getStorageService(), cleanUp = async () => {
      for (const last = years + 2; years < last; years++) await remoteWorkspaceSnapshotRetentionService(t.db, { storage, mode: "on", batchSize: 500,
        now: () => new Date(Date.now() + (years + 1) * 365 * 24 * 60 * 60_000) }).tick();
    };
    // The save before it comes back first. It stays: the only one after it can't be verified.
    const older = (await snapshots()).find(row => row.id === before.saved.parentSnapshotId)!;
    await putBack({ saved: older });
    await cleanUp();
    expect((await snapshots()).find(row => row.id === older.id)!.status).toBe("committed");
    expect(await inStore(older)).toBe(true);
    await putBack(before);
    await cleanUp();
    // The clean-up did its work: with the save after it whole again, the older one is replaced and goes.
    expect((await fetch(objectUrl(older.objectKey!), { method: "HEAD" })).status).toBe(404);
    expect((await snapshots()).find(row => row.id === before.saved.id)).toMatchObject({ status: "committed", objectKey: before.saved.objectKey, deleteAfter: null });
    expect((await fetch(objectUrl(before.saved.objectKey!), { method: "HEAD" })).status).toBe(200);
  }, 280_000);

  const NEWEST = "The newest save of this task's files is missing. The task goes on from an older one, made ";
  /** What the person reads: how much is missing, and not when it was saved. */
  const ofSpan = (made: string, those: string) => `${NEWEST}${made} earlier. Changes to files from ${those} may be gone; the conversation is all still here. `
    + "If something you need is missing, ask the agent to do it again.";
  const VERSION = "The newest saved files of this task are missing. It goes on from the version saved at ";
  /** What the agent reads: the time itself, as it compares commits with it. */
  const ofVersion = (row: Saved) => `${VERSION}${row.createdAt.toISOString().slice(0, 16).replace("T", " ")} UTC; what was changed after that is not in it.`;
  const DONT_FORCE = "The remote can be ahead of this folder: fetch before you go on, and never force a push.";
  /** Four finished turns, each with its save. `draft.txt` says in which one it was saved; so does a commit that was never pushed. Then
   * the box is gone. */
  async function savedFourTimes() {
    const own: string[] = [];
    await t.say("Check January."); await t.drain();
    for (const month of ["February", "March", "May"]) {
      await writeFile(join(await folder(), "draft.txt"), `saved in ${month}\n`);
      await git(await folder(), "commit", "--quiet", "--allow-empty", "-m", month);
      own.unshift(await git(await folder(), "rev-parse", "HEAD"));
      await t.say(`Check ${month}.`); await t.drain();
    }
    expect((await t.runs()).map(run => run.status)).toEqual(Array(4).fill("succeeded"));
    await t.heartbeat.drainActiveRunExecutions();
    const { id } = await workspace(), current = await authority(), rows = (await snapshots()).filter(row => row.executionWorkspaceId === id);
    const newest = rows.find(row => row.id === current.snapshotId)!, older = await olderOf(newest);
    expect(older.length).toBeGreaterThanOrEqual(3);
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === newest.sourceRunId), { timeout: 15_000 }).toBe(true);
    await removeBox();
    return { newest, older, own };
  }

  const MINUTE = 60_000, HOUR = 60 * MINUTE;
  boxIt.each([["the next older save is there", 0, 24.1 * MINUTE, "25 minutes", "those 25 minutes"], ["the next older save is damaged", 1, 59_000, "less than a minute", "that time"],
    ["the next older save is damaged, and only the server's cache has it whole", 1, 90.5 * MINUTE, "about 2 hours", "those 2 hours"],
    ["the next older save is to be deleted", 1, 49 * HOUR, "about 3 days", "those 3 days"],
    ["its owner gave the next older save up", 1, MINUTE, "1 minute", "that minute"]] as const)("goes on from an older save of the folder, once, and says so: %s", async (how, taken, span, made, those) => {
    await withRepositories("main.git", "second.git");
    const { newest, older, own } = await savedFourTimes(), next = older[0]!, savedAt = new Date(newest.createdAt.getTime() - span);
    await t.db.update(executionWorkspaceSnapshots).set({ createdAt: savedAt }).where(eq(executionWorkspaceSnapshots.id, older[taken]!.id));
    const expected = { ...older[taken]!, createdAt: savedAt };
    await takeAway(newest.objectKey!);
    const cached = how.endsWith("cache has it whole");
    /** Opens the next older save as a start does. */
    const open = async () => loadWorkspaceSnapshotArchive({ storage: getStorageService(), targetPath: join(directory, randomUUID()),
      reference: (await getWorkspaceSnapshot(t.db, { companyId: t.companyId, workspaceId: next.executionWorkspaceId, snapshotId: next.id }))! });
    if (cached) await open();
    if (how.includes("damaged")) {
      const bytes = Buffer.from(await (await fetch(objectUrl(next.objectKey!))).arrayBuffer());
      bytes[bytes.length >> 1]! ^= 1;
      expect((await fetch(objectUrl(next.objectKey!), { method: "PUT", body: bytes })).status).toBe(200);
    }
    if (cached) await open();
    if (how.endsWith("deleted")) await t.db.update(executionWorkspaceSnapshots).set({ status: "delete_requested" }).where(eq(executionWorkspaceSnapshots.id, next.id));
    if (how.endsWith("up")) await t.db.update(executionWorkspaceSnapshots).set({ metadata: { ...next.metadata, retirementActivityId: randomUUID() } }).where(eq(executionWorkspaceSnapshots.id, next.id));
    expect(expected.status).toBe("superseded"); expect(expected.deleteAfter).not.toBeNull();
    // The remote is ahead meanwhile.
    const root = join(directory, "remotes/main.git"), later = `later-${randomUUID()}.txt`;
    await writeFile(join(root, later), "later\n"); await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "Later");

    await t.say(WORDS); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    const runs = await t.runs(), turns = await t.turns();
    expect(runs.map(run => run.status), runs.at(-1)!.error ?? "").toEqual(Array(5).fill("succeeded"));
    expect(runs.at(-1)!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2, 3, 4]);
    expect(await t.heard(WORDS)).toBe(1);
    // Its files, and Git as it was saved: nothing fetched, no branch changed.
    const path = await folder();
    expect(await readFile(join(path, "draft.txt"), "utf8")).toBe(`saved in ${["March", "February"][taken]}\n`);
    expect(existsSync(join(path, later))).toBe(false);
    expect(await git(path, "rev-parse", "HEAD")).toBe(own[taken + 1]);
    expect(await git(path, "rev-parse", "origin/main")).not.toBe(await git(root, "rev-parse", "HEAD"));
    // Both are told, once: the person how much is missing, the agent since when.
    expect((await said()).filter(text => text.includes(NEWEST))).toEqual([ofSpan(made, those)]);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).find(comment => comment.body.includes(NEWEST))!.presentation)
      .toMatchObject({ title: "Newest files are missing", detailsDefaultOpen: true });
    const told = turns.filter(turn => turn.text!.includes(DONT_FORCE));
    expect(told.map(turn => turn.text)).toEqual([expect.stringContaining(ofVersion(expected))]);
    expect(told[0]!.text).toContain(WORDS);
    // The older one is current again and has no end. The missing one stays apart with its key.
    expect(await authority()).toMatchObject({ snapshotId: expected.id, dirty: false });
    const rows = await snapshots();
    expect(rows.find(row => row.id === expected.id)).toMatchObject({ status: "committed", deleteAfter: null });
    expect(rows.find(row => row.id === newest.id)).toEqual(newest);
    expect(rows.filter(row => row.parentSnapshotId === newest.id)).toEqual([]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest.id, objectKey: newest.objectKey, older: { snapshotId: expected.id } }]);
    expect(await recorded(newest.id)).toEqual([expect.objectContaining({ objectKey: newest.objectKey, setAside: true, olderSnapshotId: expected.id })]);

    // A later start of a server that has nothing in its cache opens the same save.
    if (cached) {
      await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
      await expect(open()).rejects.toThrow("remote_workspace_snapshot_object_hash_mismatch");
      await removeBox();
      await t.say("Check April again."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("saved in February\n");
    }

    // From here on it is an ordinary task, and its next save comes after the older one.
    await writeFile(join(await folder(), "draft.txt"), "written again\n");
    await t.say("Check June."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    const { snapshotId } = await authority();
    expect((await snapshots()).find(row => row.id === snapshotId)).toMatchObject({ parentSnapshotId: expected.id, status: "committed" });
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("written again\n");
    expect((await said()).filter(text => text.includes(NEWEST))).toHaveLength(1);
    expect((await t.turns()).filter(turn => turn.text!.includes(DONT_FORCE))).toHaveLength(1);
  }, 280_000);

  boxIt("waits for a person when three other folders have lost their newest save within the hour, also when that happens at the same time", async () => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    await takeAway(newest.objectKey!);
    const lost = (db: typeof t.db, entityId: string) => db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "remote-workspaces",
      action: "workspace.snapshot_missing", entityType: "execution_workspace", entityId, details: { setAside: true } });
    // Two other folders, one of them twice. The third one is just being given up by another start, which hasn't finished.
    const [first, second, third] = [randomUUID(), randomUUID(), randomUUID()];
    for (const id of [first, first, second]) await lost(t.db, id);
    const log = vi.spyOn(logger, "error"), decision = sql`hashtextextended('remote-workspace-missing-save', 0)`;
    const waits = () => t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and not granted and ((classid::bigint << 32) | objid::bigint) = ${decision}`);
    let ended!: Promise<unknown>;
    await t.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(${decision})`);
      await lost(tx as unknown as typeof t.db, third);
      ended = t.say(WORDS).then(() => t.drain());
      await expect.poll(async () => (await waits()).length, { timeout: 60_000 }).toBe(1);
    });
    await ended;
    const stopped = async () => {
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      expect(await authority()).toMatchObject({ snapshotId: newest.id, dirty: false });
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
      expect((await snapshots()).find(row => row.id === older[0]!.id)).toMatchObject({ status: "superseded" });
      expect(await t.heard(WORDS)).toBe(0);
    };
    await stopped();
    expect(await offered()).toContain("the same happened to other folders on this server within the last hour");
    expect(await shown()).toEqual({ title: "Saved files are missing", message: expect.stringContaining("the same happened to other folders on this server within the last hour"),
      lost: expect.stringContaining("from an older save") });
    expect(await recorded(newest.id)).toEqual([expect.objectContaining({ objectKey: newest.objectKey, setAside: false, manyAtOnce: true })]);
    expect(log.mock.calls.filter(([, text]) => String(text).includes("Many saved workspaces are missing"))).toHaveLength(1);
    log.mockRestore();
    // The hour is over and nobody has looked: a message alone still doesn't take the task back to an older day.
    await t.db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '61 minutes'` }).where(eq(activityLog.action, "workspace.snapshot_missing"));
    await t.say("Are you there?"); await t.drain();
    await stopped();
    // Nor does "Try again", which only looks once more.
    await press();
    await stopped();
    expect((await shown())?.lookedAgainAt).toBe((await t.runs()).at(-1)!.finishedAt!.toISOString());
    await press("person", "goes on without");
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("saved in March\n");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest.id, older: { snapshotId: older[0]!.id } }]);
  }, 280_000);

  const TAKEN_AWAY = {
    "its object comes back": async () => {},
    "somebody stops the run": async (runId: string) => { void t.heartbeat.cancelRun(runId); await expect.poll(async () => { const [row] = await t.db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)); return row!.status !== "running" || Object.keys(row!.resultJson ?? {}).some(key => /cancellation/iu.test(key)); }, { timeout: 60_000 }).toBe(true); },
    "another server takes the run over": async (runId: string) => { await t.db.update(heartbeatRuns).set({ controllerBootId: randomUUID() }).where(eq(heartbeatRuns.id, runId)); },
    "the server's hold on the run ends": async (runId: string) => { await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, runId)); },
    "its sandbox is released": async (runId: string) => { await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.heartbeatRunId, runId)); },
  };
  boxIt.each(Object.keys(TAKEN_AWAY) as Array<keyof typeof TAKEN_AWAY>)("gives nothing up when %s while the store is asked", async what => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    let back = false, asked = 0;
    store.answer = (req, res) => {
      const reads = req.method === "GET" || req.method === "HEAD";
      if (reads && !back && req.url!.includes(newest.objectKey!)) { res.writeHead(404, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : "<Error><Code>NoSuchKey</Code></Error>"); return true; }
      // The next older save is being looked at: the newest one has been asked for twice by then. The answer waits until it has happened.
      if (req.method !== "HEAD" || !req.url!.includes(older[0]!.objectKey!) || asked++) return false;
      void t.runs().then(runs => TAKEN_AWAY[what](runs.at(-1)!.id)).finally(() => { back = what.startsWith("its object"); res.writeHead(200, { "content-length": String(older[0]!.byteSize) }).end(); });
      return true;
    };
    await t.say(WORDS); await t.drain();
    expect(asked).toBeGreaterThan(0);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await authority()).toMatchObject({ snapshotId: newest.id, dirty: false });
    expect((await snapshots()).find(row => row.id === older[0]!.id)).toMatchObject({ status: "superseded" });
    expect(await t.heard(WORDS)).toBe(0);
    store.answer = null;
    if (what.startsWith("its object") || what.startsWith("somebody")) await expectWholeAgainWith("saved in May\n");
  }, 280_000);
  /** Once the fault is over, the newest save opens. */
  async function expectWholeAgainWith(draft: string) {
    await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe(draft);
  }

  boxIt("keeps the older save that is current again, also when the clean-up runs a year later", async () => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    await takeAway(newest.objectKey!);
    // The start ends after it took the older save and before it saved anything itself.
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      req.resume(); res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say("Check April."); await t.drain();
    expect(await authority()).toMatchObject({ snapshotId: older[0]!.id });
    const storage = getStorageService(), current = async () => (await snapshots()).find(row => row.id === older[0]!.id)!;
    expect(await current()).toMatchObject({ status: "committed", deleteAfter: null });
    for (const years of [1, 2]) await remoteWorkspaceSnapshotRetentionService(t.db, { storage, mode: "on", batchSize: 500,
      now: () => new Date(Date.now() + years * 365 * 24 * 60 * 60_000) }).tick();
    expect(await current()).toMatchObject({ status: "committed", deleteAfter: null });
    expect(await inStore(older[0]!)).toBe(true);
  }, 280_000);

  /** The repositories that count as saved with the folder's current save, and those that this save really holds. */
  async function savedRepositories() {
    const { id, metadata } = await workspace(), { snapshotId } = await authority();
    const listed = metadata!.remoteWorkspaceSnapshotRepositories as { snapshotId: string; repositories: { relativePath: string }[] };
    expect(listed.snapshotId).toBe(snapshotId);
    const reference = (await getWorkspaceSnapshot(t.db, { companyId: t.companyId, workspaceId: id, snapshotId: snapshotId! }))!, targetPath = join(directory, randomUUID());
    // Past the server's cache: a save that it holds would be opened from there, also when the store has lost it.
    await loadWorkspaceSnapshotArchive({ storage: getStorageService(), targetPath, reference, bypassCache: true });
    const held = await readRemoteWorkspaceArchiveDirectories(targetPath, reference.manifestDigest);
    return { snapshotId, listed: listed.repositories.map(repository => repository.relativePath), held: (path: string) => held.has(path) };
  }

  boxIt("doesn't count a repository as saved that the older save doesn't hold", async () => {
    await withRepositories("main.git", "second.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl), relativePath = taskRepositoryRelativePath(repositoryIdentity);
    await t.heartbeat.drainActiveRunExecutions();
    const { snapshotId: without, listed: [second] } = await savedRepositories();
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    await t.say("Check May."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    expect((await savedRepositories()).listed.sort()).toEqual([second, relativePath].sort());
    await removeBox();
    // Every save after the first turn is gone, also one that was made when the sandbox was closed.
    const kept = (await snapshots()).find(row => row.id === without)!;
    for (const row of await snapshots()) if (row.executionWorkspaceId === kept.executionWorkspaceId && row.generation > kept.generation && row.objectKey && await inStore(row)) await takeAway(row.objectKey);
    // The start took the older save, and can't save anything itself.
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      req.resume(); res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say("Check June."); await t.drain();
    const taken = await savedRepositories();
    expect(taken).toMatchObject({ snapshotId: without, listed: [second] });
    expect([taken.held(second!), taken.held(relativePath)]).toEqual([true, false]);
    // The store takes saves again: the repository comes back, and is saved with the folder.
    store.answer = null;
    await t.say(WORDS); await t.drain(); await serverWorks(12, async () => await t.heard(WORDS) > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
    const after = await savedRepositories();
    expect(after.listed.sort()).toEqual([second, relativePath].sort());
    expect([after.held(second!), after.held(relativePath)]).toEqual([true, true]);
  }, 280_000);

  boxIt("fetches a repository that was added to the task after the older save", async () => {
    await withRepositories("main.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl), relativePath = taskRepositoryRelativePath(repositoryIdentity);
    await t.say("Check March."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    const without = (await authority()).snapshotId;
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    await t.say("Check May."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    const newest = (await snapshots()).find(row => row.id === without)!, later = (await snapshots()).filter(row => row.executionWorkspaceId === newest.executionWorkspaceId && row.generation > newest.generation && row.objectKey);
    expect(later.length).toBeGreaterThan(0);
    await removeBox();
    for (const row of later) await takeAway(row.objectKey!);
    await t.say(WORDS); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ older: { snapshotId: without } }]);
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
  }, 280_000);

  boxIt("tells both tasks in a shared folder when it goes on from the other task's save", async () => {
    await withRepositories("main.git");
    await savedAndBoxGone();
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId)), older = (await snapshots()).find(row => row.sourceRunId !== null && row.status === "committed" && row.executionWorkspaceId === task!.executionWorkspaceId)!;
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      await writeFile(join(await folder(), "of-the-second.txt"), "of the second task\n");
      await t.say("Check July."); await t.drain();
      await t.heartbeat.drainActiveRunExecutions();
      const newestId = async () => { const now = await authority(); return now.dirty ? older.id : now.snapshotId; };
      await expect.poll(newestId, { timeout: 15_000 }).not.toBe(older.id);
      const id = await newestId(), newest = (await snapshots()).find(row => row.id === id)!;
      await removeBox();
      for (const row of [newest, ...(await olderOf(newest)).filter(row => row.generation > older.generation)]) await takeAway(row.objectKey!);
      for (const each of [second, first]) {
        t = each;
        await t.say(WORDS); await t.drain();
        expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
        expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
        expect(existsSync(join(await folder(), "of-the-second.txt"))).toBe(false);
        expect((await said()).filter(text => text.includes(NEWEST))).toHaveLength(1);
        expect((await t.turns()).filter(turn => turn.text!.includes(DONT_FORCE)).map(turn => turn.text)).toEqual([expect.stringContaining(WORDS)]);
        await removeBox();
      }
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt("goes on without a repository whose remote refuses, and fetches it when it opens again", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), REFUSED);
    await t.say(WORDS); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git"], refused: ["closed.git"] });
    // Still closed at the next starts, in the same sandbox and in another one: they go on as well, and the agent reads it each time.
    const heardLast = async () => (await t.turns()).at(-1)!.text!, STILL = "The remote of closed still refuses access";
    await t.say("Check May again."); await t.drain();
    expect(await heardLast()).toContain(STILL);
    await removeBox();
    await t.say("Check June."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await heardLast()).toContain(STILL);
    expect((await said()).filter(text => text.includes("refused"))).toHaveLength(1);
    await rm(join(directory, "closed"));
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(existsSync(join(await folder(), (await repositories())["closed.git"]!, "code.txt"))).toBe(true);
    expect(await heardLast()).toContain("closed could be fetched now and is in the folder.");
    expect((await said()).filter(text => text === "The repository closed is in the folder now.")).toHaveLength(1);
    // Both stand open: closed, only the title would be seen.
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
      .filter(comment => comment.body.includes(SAYS_MISSING) || comment.body.includes("in the folder now")).map(comment => comment.presentation))
      .toMatchObject([{ title: "Saved files are missing", detailsDefaultOpen: true }, { title: "Repositories of this task", detailsDefaultOpen: true }]);
    await t.say("Check August."); await t.drain();
    expect(await heardLast()).not.toContain("savedFolderNotice");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4, 5, 6]);
  }, 280_000);

  boxIt("waits for a repository whose remote can't be reached", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), UNREACHABLE);
    await t.say(WORDS); await t.drain();
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "provider_transport_failed" });
    expect(await t.heard(WORDS)).toBe(0);
    await rm(join(directory, "closed"));
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "closed.git"] });
  }, 280_000);

  boxIt("fetches a repository again that was added to the task later, also when its remote was rewritten", async () => {
    await withRepositories("main.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl);
    await writeFile(join(third, "own.txt"), `${randomUUID()}\n`); await git(third, "add", "."); await git(third, "commit", "--quiet", "-m", "To be rewritten");
    const relativePath = taskRepositoryRelativePath(repositoryIdentity), rewritten = await git(third, "rev-parse", "HEAD");
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    const added = async () => (await t.db.select().from(executionWorkspaceRepositories).where(eq(executionWorkspaceRepositories.executionWorkspaceId, (await workspace()).id)))[0]!;
    const before = await savedAndBoxGone(1);
    expect(await added()).toMatchObject({ state: "ready", pinnedCommit: rewritten, branchName: "main" });
    await writeFile(join(third, "own.txt"), `${randomUUID()}\n`); await git(third, "commit", "--quiet", "-a", "--amend", "-m", "Rewritten");
    await loseFolder(before.saved);
    await t.say(WORDS); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git"] });
    expect(await added()).toMatchObject({ state: "ready", pinnedCommit: await git(third, "rev-parse", "HEAD") });
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
    for (const text of [(await said()).find(text => text.includes(SAYS_MISSING))!, (await t.turns()).at(-1)!.text!]) expect(text).toContain("third");
    expect((await t.turns()).at(-1)!.text).toContain(`third (branch main, commit ${await heads("third.git")})`);
  }, 280_000);

  boxIt("goes on in an empty folder when the task's main repository refuses", async () => {
    await withRepositories("closed.git", "second.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), REFUSED);
    await t.say(WORDS); await t.drain();
    const root = await folder();
    expect(existsSync(join(root, ".git"))).toBe(false);
    expect(await git(join(root, (await repositories())["second.git"]!), "rev-parse", "HEAD")).toMatch(new RegExp(`^${await heads("second.git")}`));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    const told = (await said()).filter(text => text.includes(SAYS_MISSING));
    expect(told).toEqual([expect.stringContaining("The repository closed isn't in the folder either: access to it was refused. Once access works again, ask the agent here to fetch it.")]);
    expect(told[0]).toContain("with the repository second fetched again");
    expect((await t.turns()).at(-1)!.text).toContain(`In it, fetched again from the remote: second (branch main, commit ${await heads("second.git")}).`);
    // What the notice says to do holds: what is fetched into the folder in a turn is saved with it and comes back in the next sandbox.
    await removeBox(); await rm(join(directory, "closed"));
    await t.say("Check June."); await t.drain();
    const again = await folder();
    expect(existsSync(join(again, ".git"))).toBe(false);
    await git(again, "init", "--quiet", "--initial-branch=main"); await git(again, "remote", "add", "origin", `${REMOTE}closed.git`);
    await git(again, "fetch", "--quiet", join(directory, "remotes/closed.git"), "main"); await git(again, "checkout", "--quiet", "-B", "main", "FETCH_HEAD");
    await t.say("Check July."); await t.drain();
    await removeBox();
    await t.say("Check August."); await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(Array(6).fill("succeeded"));
    expect(await git(await folder(), "rev-parse", "HEAD")).toMatch(new RegExp(`^${await heads("closed.git")}`));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4, 5]);
  }, 280_000);

  /** The folder comes back whole once the fault is over: nothing was given up. */
  async function expectNothingGivenUp(before: Awaited<ReturnType<typeof savedAndBoxGone>>) {
    expect(await authority()).toMatchObject({ snapshotId: before.saved.id, dirty: false });
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await t.heard(WORDS)).toBe(0);
    expect((await said()).filter(text => text.includes(SAYS_MISSING))).toEqual([]);
  }
  async function expectWholeAgain(before: Awaited<ReturnType<typeof savedAndBoxGone>>) {
    await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect((await workspace()).providerRef).toBe(before.folder);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
    expect(turns.filter(turn => turn.text!.includes(SAYS_MISSING))).toEqual([]);
    // The message that had met the refusal is read too.
    expect(turns.at(-1)!.text).toContain(WORDS);
    expect(await shown()).toBeUndefined();
  }
  const answers = (status: number, code: string) => (req: IncomingMessage, res: ServerResponse) => {
    if (!snapshotRequest(req)) return false;
    res.writeHead(status, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : `<Error><Code>${code}</Code></Error>`);
    return true;
  };

  boxIt.each([
    ["denies access", answers(403, "AccessDenied")],
    ["has no such bucket", answers(404, "NoSuchBucket")],
    ["first says it isn't there and then that it is", (req: IncomingMessage, res: ServerResponse) => req.method === "GET" && answers(404, "NoSuchKey")(req, res)],
  ])("never starts on an empty folder when the store %s", async (_, answer) => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    let reached = 0;
    store.answer = (req, res) => { const own = snapshotRequest(req) && answer(req, res); if (own) reached++; return own; };
    await t.say(WORDS); await t.drain();
    expect(reached).toBeGreaterThan(0);
    await expectNothingGivenUp(before);
    expect(await offered()).not.toContain(WITHOUT);
    store.answer = null;
    await expectWholeAgain(before);
  }, 280_000);

  /** What the task says and what its open cards say. */
  const offered = async () => [...await said(), ...(await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction)].join(" ");
  const WITHOUT = "Go on without the saved files only if you can do without them";

  /** Whatever is asked for isn't there, unless it is spared, and what is written now can be read again. */
  function anotherPrefix(spared: (req: IncomingMessage) => boolean = () => false) {
    const written = new Set<string>();
    return (req: IncomingMessage, res: ServerResponse) => {
      const path = req.url!.split("?")[0]!;
      if (req.method === "PUT") written.add(path);
      if (req.method !== "GET" && req.method !== "HEAD" || written.has(path) || spared(req)) return false;
      res.writeHead(404, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : "<Error><Code>NoSuchKey</Code></Error>");
      return true;
    };
  }

  const notAFolder = (req: IncomingMessage) => !snapshotRequest(req);
  /** The conversation can be fetched, so that a start can go on, and nothing else is found. */
  const theConversation = (req: IncomingMessage) => req.method === "GET" && !snapshotRequest(req);

  boxIt.each([["the company's files, as after a wrong setting", undefined], ["its saved folders, as after a move that left them out", notAFolder]])(
    "waits for a person when the store has none of %s", async (_, spared) => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(spared);
    // Another task goes on saving there: what was stored after the change is found, and proves nothing.
    const first = t, second = t = await refusingSandboxTask(fixture);
    try { await withRepositories("second.git"); await t.say("Check July."); await t.drain(); expect((await t.runs())[0]!.status).toBe("succeeded"); expect((await authority()).snapshotId).not.toBeNull(); }
    finally { t = first; await second.close(); }
    // The second task has replaced the settings of the first.
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", t.controller); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(t.controller, "../pack"));
    await t.say(WORDS); await t.drain();
    await expectNothingGivenUp(before);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    expect(await said()).toEqual(expect.arrayContaining([expect.stringContaining("no other saved files of this organization either")]));
    expect(await offered()).toContain(WITHOUT);
    expect(await recorded(before.saved.id)).toEqual([expect.objectContaining({ objectKey: before.saved.objectKey, setAside: false })]);
    expect(await offered()).not.toContain(before.saved.objectKey);
    expect(await offered()).not.toContain("The saved version was kept");
    store.answer = null;
    await expectWholeAgain(before);
  }, 280_000);

  boxIt.each([["a message", false, false, true], ["Retry", true, false, true], ["Retry in a folder that tasks share", true, false, false],
    ["the choice to go on without the files while the store still has none of the company's", true, true, true]] as const)(
    "goes on at %s after a start that ended for want of the saved folder", async (_, retry, stillWrong, own) => {
    ownFolder = own;
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix();
    await t.say(retry ? WORDS : "Check May again."); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    await loseFolder(before.saved);
    store.answer = stillWrong ? anotherPrefix(theConversation) : null;
    if (retry) await press("person", stillWrong ? "goes on without" : "tries again"); else { await t.say(WORDS); await t.drain(); }
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt.each([["alone", false], ["beside others", true]] as const)("gives files up only when a person chooses that, and not at their Retry or when an agent chooses it that they allowed to retry, the server %s", async (_, shared) => {
    await beside(shared);
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.presentation?.title === "Saved files are missing")
      .map(comment => comment.metadata?.recoveryResponsibility)).toEqual(["user"]);
    expect(await shown()).toEqual({ title: "Saved files are missing", message: expect.stringContaining("no other saved files of this organization either"),
      lost: expect.stringContaining("in a new folder") });
    for (const [n, [by, what]] of ([["agent", "goes on without"], ["person", "tries again"]] as const).entries()) {
      await press(by, what);
      expect((await t.runs()).length).toBe(4 + n);
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      await expectNothingGivenUp(before);
      // The page can tell this look from the one before.
      expect((await shown())?.lookedAgainAt).toBe((await t.runs()).at(-1)!.finishedAt!.toISOString());
    }
    await press("person", "goes on without");
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("keeps the files that a person went on without, also when the new folder has been saved since and the clean-up comes nine days later", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    await press("person", "goes on without");
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    // The settings are right again, so the old files are in the store. The task has saved its new folder twice since.
    store.answer = null;
    for (const [n, words] of ["Check June.", "Check July."].entries()) {
      await writeFile(join(await folder(), "new.txt"), `${n}\n`);
      await t.say(words); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    }
    const old = eq(executionWorkspaceSnapshots.id, before.saved.id), given = async () => (await t.db.select().from(executionWorkspaceSnapshots).where(old))[0]!;
    const later = (await snapshots()).filter(row => row.executionWorkspaceId === before.saved.executionWorkspaceId && row.generation > before.saved.generation);
    expect(later.length).toBeGreaterThan(1);
    const date = (column: typeof executionWorkspaceSnapshots.createdAt | typeof executionWorkspaceSnapshots.deleteAfter) => sql`${column} - interval '9 days'`;
    await t.db.update(executionWorkspaceSnapshots).set({ createdAt: date(executionWorkspaceSnapshots.createdAt), updatedAt: sql`${executionWorkspaceSnapshots.updatedAt} - interval '9 days'`,
      deleteAfter: date(executionWorkspaceSnapshots.deleteAfter) }).where(eq(executionWorkspaceSnapshots.companyId, t.companyId));
    const cleaner = remoteWorkspaceSnapshotRetentionService(t.db, { storage: getStorageService(), mode: "on", batchSize: 500 });
    for (let pass = 1; pass <= 2; pass++) {
      await cleaner.tick();
      expect(await given(), `pass ${pass}`).toMatchObject({ status: "committed", deleteAfter: null, objectKey: before.saved.objectKey });
      expect(await inStore(before.saved), `pass ${pass}`).toBe(true);
      // The next pass a month on: a date that this one had set would be over.
      await t.db.update(executionWorkspaceSnapshots).set({ deleteAfter: sql`${executionWorkspaceSnapshots.deleteAfter} - interval '30 days'` }).where(eq(executionWorkspaceSnapshots.companyId, t.companyId));
    }
    // The clean-up did its work: what the new folder's own next save replaced is on its way out.
    expect((await snapshots()).filter(row => later.some(({ id }) => id === row.id)).map(row => row.status)).not.toEqual(later.map(() => "committed"));
  }, 280_000);

  boxIt("hears the choice also when a Retry of the same start is still waiting", async () => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    const failed = (await t.runs()).at(-1)!, ask = { db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: failed.id };
    const waiting = await requestTaskRetry({ ...ask, idempotencyKey: randomUUID() }), key = randomUUID();
    const chosen = await requestTaskRetry({ ...ask, idempotencyKey: key, withoutSavedFiles: true });
    expect(chosen).toMatchObject({ accepted: true, requestId: waiting.requestId });
    await expect(requestTaskRetry({ ...ask, idempotencyKey: key })).rejects.toMatchObject({ status: 409 });
    await t.heartbeat.resumeTaskRetry(t.companyId, waiting.requestId!); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("doesn't give up what another task saved in the shared folder after the failed start", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    store.answer = null;
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId));
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      await writeFile(join(await folder(), "draft.txt"), "newer, of the second task\n");
      await t.say("Check July."); await t.drain();
      expect((await t.runs()).map(run => [run.status, run.error])).toEqual([["succeeded", null], ["succeeded", null]]);
      await t.heartbeat.drainActiveRunExecutions();
      const newer = await authority();
      expect(newer.snapshotId).not.toBe(before.saved.id); expect(newer.dirty).toBe(false);
      await removeBox();
      t = first;
      store.answer = anotherPrefix(theConversation);
      await press("person", "goes on without");
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      expect(await authority()).toMatchObject({ snapshotId: newer.snapshotId, dirty: false });
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
      store.answer = null;
      await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("newer, of the second task\n");
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt.each(["is still being stopped", "could not be stopped at first"])("answers a message that comes while the failed start's sandbox %s", async how => {
    ownFolder = true;
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix();
    let open = () => {}, asked = 0;
    const gate = new Promise<void>(resolve => { open = resolve; });
    t.provider.beforeStopped = () => {
      asked++;
      if (how.startsWith("is")) return gate;
      if (asked === 1) throw new Error("The stop was not confirmed");
    };
    await t.say("Check May again.");
    const ending = t.drain();
    await expect.poll(() => asked, { timeout: 90_000 }).toBeGreaterThan(0);
    await loseFolder(before.saved);
    store.answer = null;
    await t.say(WORDS);
    expect(await t.heard(WORDS)).toBe(0);
    open();
    await ending;
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("refuses a damaged saved folder as before", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    const bytes = Buffer.from(await (await fetch(objectUrl(before.saved.objectKey!))).arrayBuffer());
    bytes[bytes.length >> 1]! ^= 1;
    expect((await fetch(objectUrl(before.saved.objectKey!), { method: "PUT", body: bytes })).status).toBe(200);
    await t.say(WORDS); await t.drain();
    await expectNothingGivenUp(before);
    expect((await t.runs()).at(-1)!.status).not.toBe("succeeded");
  }, 280_000);

  boxIt.each([["while the repositories are fetched", true], ["before the new folder has its first save", true], ["while the saved folder is opened, which is there", false]] as const)("goes on when the server stops %s", async (when, gone) => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone(), other = await t.otherServer();
    if (gone) await loseFolder(before.saved);
    const stopped = new Promise<void>(resolve => other.child.once("exit", () => resolve()));
    let held = 0;
    if (when === "while the repositories are fetched") {
      await writeFile(join(directory, "hold"), "");
    } else store.answer = (req) => {
      if (held || req.method !== (gone ? "PUT" : "GET") || !req.url!.includes("/workspace-snapshots/")) return false;
      held++; other.child.kill("SIGKILL");
      return true;
    };
    void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
    if (when === "while the repositories are fetched") {
      await expect.poll(() => existsSync(join(directory, "held")), { timeout: 60_000 }).toBe(true);
      held++; other.child.kill("SIGKILL");
      await rm(join(directory, "hold"));
    }
    await stopped;
    expect(held).toBe(1);
    store.answer = null;
    expect(await t.heard(WORDS)).toBe(0);
    await serverWorks(12, answered);
    if (gone) return expectGoesOn(before, { fetched: ["main.git", "second.git"] });
    expect(await t.heard(WORDS)).toBe(1);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
  }, 280_000);

  boxIt("goes on when the new folder could not be saved for the first time", async () => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    let refusals = 0;
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      refusals++; req.resume();
      res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say(WORDS); await t.drain();
    expect(refusals).toBeGreaterThan(0);
    store.answer = null;
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("tells every task that had worked in a shared folder", async () => {
    await withRepositories("main.git", "second.git");
    await savedAndBoxGone();
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId));
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await t.runs()).map(run => [run.status, run.error])).toEqual([["succeeded", null]]);
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
      // A save of its own: the server still has the archive that this start fetched, and would open that one.
      await writeFile(join(await folder(), "later.txt"), "of the second task\n");
      await t.say("Check July."); await t.drain();
      await t.heartbeat.drainActiveRunExecutions();
      await removeBox();
      const { snapshotId, dirty } = await authority(), saved = (await snapshots()).find(row => row.id === snapshotId)!;
      expect(dirty).toBe(false);
      await loseFolder(saved);
      for (const each of [first, second]) {
        t = each;
        await t.say(WORDS); await t.drain();
        const turns = await t.turns();
        expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
        expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
        expect(turns.filter(turn => turn.text!.includes(TELLS_AGENT)).map(turn => turn.text)).toEqual([expect.stringContaining(WORDS)]);
        expect((await said()).filter(text => text.includes(SAYS_MISSING))).toHaveLength(1);
        await removeBox();
      }
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId }]);
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt("goes on in two tasks at once", async () => {
    const first = t;
    await withRepositories("main.git", "second.git");
    const beforeFirst = await savedAndBoxGone();
    const second = t = await refusingSandboxTask(fixture);
    // Each task keeps its own model behind its own environment.
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      await withRepositories("second.git", "main.git");
      const beforeSecond = await savedAndBoxGone();
      for (const before of [beforeFirst, beforeSecond]) await loseFolder(before.saved);
      await Promise.all([first.say(WORDS), second.say(WORDS)]);
      await Promise.all([first.drain(), second.drain()]);
      await expectGoesOn(beforeSecond, { fetched: ["main.git", "second.git"] });
      t = first;
      await expectGoesOn(beforeFirst, { fetched: ["main.git", "second.git"] });
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt("writes a line in the server's log for each save that was wanted and is not in the store, and none for a save that is there", async () => {
    const log = vi.spyOn(logger, "warn");
    /** Which save was wanted and what for, since the last question: one line for each time the store said that it is not there. A line names no file. */
    const lines = () => {
      const found = log.mock.calls.map(([fields]) => fields as unknown as Record<string, unknown>).filter(fields => fields?.code === "workspace_save_not_there");
      expect(found.map(fields => fields.objectKey).sort()).toEqual(store.missed.filter(key => kept.has(key)).sort());
      log.mockClear(); store.missed = [];
      for (const fields of found) {
        expect(Object.keys(fields).sort()).toEqual(["code", "companyId", "generation", "objectKey", "snapshotId", "wantedFor", "workspaceId"]);
        expect(fields).toMatchObject({ companyId: t.companyId, objectKey: kept.has(String(fields.objectKey)) ? fields.objectKey : "a save that was taken away" });
      }
      return found.map(fields => [fields.snapshotId, fields.wantedFor]);
    };
    /** A person opens the draft in Files. */
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", fileResourceRoutes(t.db, { remoteFiles: createRemoteWorkspaceFiles(t.db, {
      loadSavedWorkspace: createSavedWorkspaceLoader(t.db), openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(t.db) }) }));
    app.use(errorHandler);
    /** The next read of this save breaks off in the middle, and by then the save is gone. */
    let breaksOff: string | null = null;
    // Files reads parts of a save. The store of these tests has whole objects only, so the parts are cut here.
    store.answer = (req, res) => {
      const range = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range ?? ""), key = keyOf(req);
      if (req.method !== "GET" || (!range && key !== breaksOff)) return false;
      void fetch(`${store.endpoint}${req.url}`).then(async whole => {
        const bytes = Buffer.from(await whole.arrayBuffer());
        if (!whole.ok) return void res.writeHead(counted(req, whole.status), { "content-type": "application/xml" }).end(bytes);
        const from = Number(range?.[1] ?? 0), part = bytes.subarray(from, range ? Number(range[2]) + 1 : undefined);
        res.writeHead(range ? 206 : 200, { "content-length": part.length, etag: whole.headers.get("etag")!,
          ...(range ? { "content-range": `bytes ${from}-${from + part.length - 1}/${bytes.length}` } : {}) });
        // The first part that is read is only the head of the save.
        if (key !== breaksOff || part.length < 100) return void res.end(part);
        breaksOff = null; await takeAway(key);
        res.write(part.subarray(0, part.length >> 1), () => res.destroy());
      }).catch(() => res.destroy());
      return true;
    };
    const opened = async () => request_(app).get(`/api/issues/${t.issueId}/file-resources/content`).query({ path: "draft.txt", workspace: "execution" });
    try {
      await withRepositories("main.git");
      const { newest, older } = await savedFourTimes();
      expect(JSON.stringify((await opened()).body)).toContain("saved in May");
      expect(lines()).toEqual([]);

      // As a store does that hides both before it deletes them.
      await takeAway(newest.objectKey!); await takeAway(older[0]!.objectKey!);
      expect((await opened()).status).toBeGreaterThanOrEqual(400);
      expect(lines()).toEqual([[newest.id, "file"]]);

      await t.say(WORDS); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("saved in February\n");
      expect(lines()).toEqual([[newest.id, "archive"], [newest.id, "asked_again"], [older[0]!.id, "older_save"], [newest.id, "asked_again"]]);

      // The folder is still in its sandbox and nothing in it changes. The save of the next turn notices that the last one is gone.
      const last = (await snapshots()).find(row => row.id === older[1]!.id)!;
      expect((await authority()).snapshotId).toBe(last.id);
      await takeAway(last.objectKey!);
      await t.say("Check June."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
      // It can ask more than once.
      expect([...new Set(lines().map(line => line.join(" ")))]).toEqual([`${last.id} unchanged_check`]);
      // So the whole folder is in the store again, in a save of its own.
      const current = (await authority()).snapshotId, now = (await snapshots()).find(row => row.id === current)!;
      expect(now).toMatchObject({ status: "committed", parentSnapshotId: last.id });
      expect([newest, ...older].map(row => row.id)).not.toContain(now.id); expect(await inStore(now)).toBe(true);

      // A save that was uploaded before is read back, and the cleanup asks for its size.
      const storage = getStorageService(), of = { companyId: t.companyId, workspaceId: last.executionWorkspaceId };
      const readBack = () => uploadWorkspaceSnapshot({ db: t.db, storage, ...of, snapshotId: last.id, archivePath: join(directory, "none"), manifestDigest: last.manifestDigest! });
      await expect(readBack()).rejects.toMatchObject({ status: 404 });
      expect(lines()).toEqual([[last.id, "readback"]]);
      await expect(verifyRetentionSnapshot(storage, last, "candidate")).rejects.toThrow("object_size_mismatch");
      expect(lines()).toEqual([[last.id, "size_check"]]);

      // The store hides a save while it is being read. The reader gets the same error as before.
      const reference = (await getWorkspaceSnapshot(t.db, { ...of, snapshotId: now.id }))!;
      breaksOff = now.objectKey!;
      await expect(loadWorkspaceSnapshotArchive({ storage, reference, targetPath: join(directory, "broken-off"), temporaryParent: directory, bypassCache: true }))
        .rejects.toMatchObject({ name: "NoSuchKey" });
      expect(lines()).toEqual([[now.id, "archive"]]);
      await putBack({ saved: now });
      breaksOff = now.objectKey!;
      const ranges = await openWorkspaceSnapshotRanges({ storage, reference });
      try { await expect((await ranges.read(0, ranges.plaintextBytes)).toArray()).rejects.toMatchObject({ name: "NoSuchKey" }); } finally { ranges.close(); }
      expect(lines()).toEqual([[now.id, "file"]]);

      // A log that can't be written changes nothing for whoever asked. Here its file is closed, and pino throws.
      const file = pino.destination({ dest: join(directory, "closed.log"), sync: true }), log_ = logger as unknown as Record<symbol, unknown>, to = pino.symbols.streamSym, before = log_[to];
      file.destroy(); log_[to] = file;
      try {
        expect(() => logger.warn("unwritten")).toThrow("SonicBoom destroyed");
        await expect(readBack()).rejects.toMatchObject({ status: 404 });
      } finally { log_[to] = before; }
      expect(log.mock.results.at(-1)).toMatchObject({ type: "throw" });
      expect(lines()).toEqual([[last.id, "readback"]]);
    } finally { log.mockRestore(); }
  }, 280_000);
});
