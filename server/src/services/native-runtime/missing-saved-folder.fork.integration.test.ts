// Fork: a task whose saved folder is missing in the store starts all the same: a new folder with its repositories, in the same
// conversation, and the person and the agent are told. Real queue, worker, PostgreSQL, store client, executor, Runner and Git.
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
import request_ from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { activityLog, agents, companyMemberships, environmentLeases, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, principalPermissionGrants, projects, projectWorkspaces } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { getStorageService } from "../../storage/index.js";
import { remoteWorkspaceSnapshotRetentionService } from "../remote-workspace-snapshot-retention.js";
import { taskRepositoryRelativePath } from "../execution-workspace-repositories.js";
import { projectRepositoryIdentity } from "../managed-project-checkout-name.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const exec = promisify(execFile);
const REFUSED = "fatal: Authentication failed for 'the remote'\n", UNREACHABLE = "fatal: unable to access 'the remote': Could not resolve host: the.remote\n";
const REMOTE = "https://git.example.invalid/team/", GITHUB = "https://github.com/example-invalid-team/", WORDS = "Check April too.";

describeEmbeddedPostgres("a task whose saved folder is missing in the store", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string;

  /** Between the server and its store. It can answer in the store's place, as an outage does. */
  const store = { endpoint: "", own: "", answer: null as null | ((req: IncomingMessage, res: ServerResponse) => boolean), asked: [] as string[] };
  const between = createServer((req, res) => {
    store.asked.push(`${req.method} ${req.url}`);
    if (store.answer?.(req, res)) return;
    const { pathname, searchParams } = new URL(req.url!, store.endpoint);
    if (searchParams.has("versions") || searchParams.has("uploads")) return void listing(searchParams, res);
    const onward = request(`${store.endpoint}${searchParams.has("versionId") ? pathname : req.url}`, { method: req.method, headers: req.headers }, answer => {
      res.writeHead(answer.statusCode!, answer.headers); answer.pipe(res);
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
    store.answer = null; ownFolder = false; projectId = undefined;
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { store.answer = null; await t?.close(); await rm(join(directory, "closed"), { force: true }); });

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

  /** The server's own periodic work, once for every five minutes that pass. */
  async function serverWorks(passes: number, done: () => Promise<boolean> = async () => false) {
    for (let pass = 0; pass < passes && !await done(); pass++) {
      for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
        const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
          and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
        await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
          sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
      }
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
  /** One press of the board's Retry button on the newest run, or the same request from the task's agent, whom a person allowed it. */
  async function press(by: "person" | "agent" = "person") {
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
    const response = await request_(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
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
  const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;

  const snapshotRequest = (req: IncomingMessage) => req.url!.includes("/workspace-snapshots/") && (req.method === "GET" || req.method === "HEAD");
  const SAYS_MISSING = "The saved files of this task are missing in the store.";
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
    for (const name of expected.refused ?? []) for (const text of [told[0], words[0]!.text]) expect(text).toContain(`${name.replace(".git", "")} refused access`);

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
    await takeAway(before.saved.objectKey!);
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
    await cleanUp();
    // The save before it stays too: the only one after it can't be verified.
    const older = (await snapshots()).find(row => row.id === before.saved.parentSnapshotId)!;
    expect(older.status).toBe("committed");
    expect((await fetch(objectUrl(older.objectKey!), { method: "HEAD" })).status).toBe(200);
    await putBack(before);
    await cleanUp();
    // The clean-up did its work: with the save after it whole again, the older one is replaced and goes.
    expect((await fetch(objectUrl(older.objectKey!), { method: "HEAD" })).status).toBe(404);
    expect((await snapshots()).find(row => row.id === before.saved.id)).toMatchObject({ status: "committed", objectKey: before.saved.objectKey, deleteAfter: null });
    expect((await fetch(objectUrl(before.saved.objectKey!), { method: "HEAD" })).status).toBe(200);
  }, 280_000);

  boxIt("goes on without a repository whose remote refuses, and fetches it when it opens again", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await takeAway(before.saved.objectKey!);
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
    expect((await said()).filter(text => text.includes("refuse"))).toHaveLength(1);
    await rm(join(directory, "closed"));
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(existsSync(join(await folder(), (await repositories())["closed.git"]!, "code.txt"))).toBe(true);
    const OPENED = "closed could be fetched now and is in the folder.";
    expect(await heardLast()).toContain(OPENED);
    expect((await said()).filter(text => text.includes(OPENED))).toHaveLength(1);
    await t.say("Check August."); await t.drain();
    expect(await heardLast()).not.toContain("savedFolderNotice");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4, 5, 6]);
  }, 280_000);

  boxIt("waits for a repository whose remote can't be reached", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await takeAway(before.saved.objectKey!);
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
    await takeAway(before.saved.objectKey!);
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
    await takeAway(before.saved.objectKey!);
    await writeFile(join(directory, "closed"), REFUSED);
    await t.say(WORDS); await t.drain();
    const root = await folder();
    expect(existsSync(join(root, ".git"))).toBe(false);
    expect(await git(join(root, (await repositories())["second.git"]!), "rev-parse", "HEAD")).toMatch(new RegExp(`^${await heads("second.git")}`));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    const told = (await said()).filter(text => text.includes(SAYS_MISSING));
    expect(told).toEqual([expect.stringContaining("closed refused access")]);
    expect(told[0]).toContain("No later start fetches closed by itself. Once its remote gives access again, ask the agent here to fetch it into the folder.");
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
  const WITHOUT = "Press Retry to go on without the saved files";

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
    expect(await said()).toEqual(expect.arrayContaining([expect.stringContaining("up to eight older saved folders of this company and found none there")]));
    expect(await offered()).toContain(WITHOUT);
    expect(await recorded(before.saved.id)).toEqual([expect.objectContaining({ objectKey: before.saved.objectKey, setAside: false })]);
    expect(await offered()).not.toContain(before.saved.objectKey);
    expect(await offered()).not.toContain("The saved version was kept");
    store.answer = null;
    await expectWholeAgain(before);
  }, 280_000);

  boxIt.each([["a message", false, false, true], ["Retry", true, false, true], ["Retry in a folder that tasks share", true, false, false],
    ["Retry while the store still has none of the company's files", true, true, true]] as const)(
    "goes on at %s after a start that ended for want of the saved folder", async (_, retry, stillWrong, own) => {
    ownFolder = own;
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix();
    await t.say(retry ? WORDS : "Check May again."); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    await takeAway(before.saved.objectKey!);
    store.answer = stillWrong ? anotherPrefix(theConversation) : null;
    if (retry) await press(); else { await t.say(WORDS); await t.drain(); }
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("gives files up only when a person presses Retry, and not when an agent does that they allowed it", async () => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    await press("agent");
    expect((await t.runs()).length).toBe(4);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    await expectNothingGivenUp(before);
    await press();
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
      await press();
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
    await expect.poll(() => asked, { timeout: 30_000 }).toBeGreaterThan(0);
    await takeAway(before.saved.objectKey!);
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
    if (gone) await takeAway(before.saved.objectKey!);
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
    await takeAway(before.saved.objectKey!);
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
      await takeAway(saved.objectKey!);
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
      for (const before of [beforeFirst, beforeSecond]) await takeAway(before.saved.objectKey!);
      await Promise.all([first.say(WORDS), second.say(WORDS)]);
      await Promise.all([first.drain(), second.drain()]);
      await expectGoesOn(beforeSecond, { fetched: ["main.git", "second.git"] });
      t = first;
      await expectGoesOn(beforeFirst, { fetched: ["main.git", "second.git"] });
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);
});
