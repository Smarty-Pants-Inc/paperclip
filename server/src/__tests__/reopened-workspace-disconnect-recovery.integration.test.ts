import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  executionWorkspaces,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issueWorkProducts,
  issues,
  projectWorkspaces,
  projects,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { executionWorkspaceRoutes } from "../routes/execution-workspaces.js";
import {
  EXECUTION_WORKSPACE_LIFECYCLE_GENERATION_METADATA_KEY,
  executionWorkspaceService,
  metadataHasReopenPendingConsumption,
} from "../services/execution-workspaces.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a client disconnect while a comment resumes a closed workspace", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let routeDb: ReturnType<typeof createDb>;
  let app: ReturnType<typeof express>;
  let server: http.Server;
  let baseUrl: string;
  const tempDirs: string[] = [];
  const responseCloseWaiters = new Map<string, () => void>();
  const recoveryLookupGateKey = 700_000_000 + Math.floor(Math.random() * 100_000_000);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("reopened-workspace-comment-disconnect-");
    db = createDb(database.connectionString);
    const appRole = "reopened_route_app";
    const appRolePassword = "reopened_route_app_test";
    await db.execute(sql.raw(`do $$ begin
      if not exists (select 1 from pg_roles where rolname = '${appRole}') then
        create role ${appRole} login password '${appRolePassword}' nosuperuser nobypassrls;
      end if;
    end $$`));
    await db.execute(sql.raw(`grant connect on database paperclip to ${appRole}`));
    await db.execute(sql.raw(`grant usage on schema public to ${appRole}`));
    await db.execute(sql.raw(`grant select, insert, update, delete on all tables in schema public to ${appRole}`));
    await db.execute(sql.raw(`grant usage, select on all sequences in schema public to ${appRole}`));
    const routeUrl = new URL(database.connectionString);
    routeUrl.username = appRole;
    routeUrl.password = appRolePassword;
    routeDb = createDb(routeUrl.toString());
    app = express();
    app.use(express.json());
    app.use((req, res, next) => {
      const closeId = req.headers["x-test-response-close-id"];
      if (typeof closeId === "string") {
        res.once("close", () => {
          const resolve = responseCloseWaiters.get(closeId);
          responseCloseWaiters.delete(closeId);
          resolve?.();
        });
      }
      next();
    });
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", source: "local_implicit", userId: "board" };
      next();
    });
    app.use("/api", issueRoutes(routeDb, {} as Parameters<typeof issueRoutes>[1]));
    app.use("/api", executionWorkspaceRoutes(routeDb));
    app.use(errorHandler);
    // Hold only the awaited `getActiveForIssue` SELECT open while the client
    // disconnects. A table lock would also block the earlier task reads because
    // the task's display-status projection queries issue_recovery_actions.
    await db.execute(sql.raw(`create or replace function reopened_workspace_recovery_lookup_gate() returns boolean language plpgsql as $$
      begin
        if pg_trigger_depth() = 0
          and current_query() ilike '%order by%'
          and current_query() ilike '%issue_recovery_actions%' then
          perform pg_advisory_xact_lock(${recoveryLookupGateKey});
        end if;
        return true;
      end $$`));
    await db.execute(sql.raw(`alter table issue_recovery_actions enable row level security`));
    await db.execute(sql.raw(`alter table issue_recovery_actions force row level security`));
    await db.execute(sql.raw(`create policy reopened_workspace_recovery_lookup_gate on issue_recovery_actions for select using (reopened_workspace_recovery_lookup_gate())`));
    await db.execute(sql.raw(`create policy reopened_workspace_recovery_lookup_gate_insert on issue_recovery_actions for insert with check (true)`));
    await db.execute(sql.raw(`create policy reopened_workspace_recovery_lookup_gate_update on issue_recovery_actions for update using (true) with check (true)`));
    await db.execute(sql.raw(`create policy reopened_workspace_recovery_lookup_gate_delete on issue_recovery_actions for delete using (true)`));
    server = http.createServer(app);
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    responseCloseWaiters.clear();
    await db.delete(activityLog);
    await db.delete(issueComments);
    await db.delete(issueRecoveryActions);
    await db.delete(issueWorkProducts);
    await db.delete(issues);
    await db.delete(executionWorkspaces);
    await db.delete(projectWorkspaces);
    await db.delete(projects);
    await db.delete(heartbeatRuns);
    await db.delete(agents);
    await db.delete(companyMemberships);
    await db.delete(companies);
    await db.delete(authUsers);
    await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  });

  afterAll(async () => {
    await new Promise<void>((resolve) => server?.close(() => resolve()));
    await db?.execute(sql.raw(`drop policy if exists reopened_workspace_recovery_lookup_gate on issue_recovery_actions`)).catch(() => undefined);
    await db?.execute(sql.raw(`drop policy if exists reopened_workspace_recovery_lookup_gate_insert on issue_recovery_actions`)).catch(() => undefined);
    await db?.execute(sql.raw(`drop policy if exists reopened_workspace_recovery_lookup_gate_update on issue_recovery_actions`)).catch(() => undefined);
    await db?.execute(sql.raw(`drop policy if exists reopened_workspace_recovery_lookup_gate_delete on issue_recovery_actions`)).catch(() => undefined);
    await db?.execute(sql.raw(`alter table issue_recovery_actions no force row level security`)).catch(() => undefined);
    await db?.execute(sql.raw(`alter table issue_recovery_actions disable row level security`)).catch(() => undefined);
    await db?.execute(sql.raw(`drop function if exists reopened_workspace_recovery_lookup_gate()`)).catch(() => undefined);
    await routeDb?.$client.end({ timeout: 5 });
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seedCompany() {
    const companyId = randomUUID();
    const userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({
      id: userId,
      name: "Board",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Disconnect comment fixture",
      issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
    });
    return { companyId, userId };
  }

  async function createGitRepo() {
    const dir = await mkdtemp(join(tmpdir(), "paperclip-disconnect-repo-"));
    tempDirs.push(dir);
    const git = (...args: string[]) =>
      execFileSync("git", args, {
        cwd: dir,
        env: {
          ...process.env,
          GIT_AUTHOR_NAME: "Test",
          GIT_AUTHOR_EMAIL: "test@example.com",
          GIT_COMMITTER_NAME: "Test",
          GIT_COMMITTER_EMAIL: "test@example.com",
        },
        stdio: "ignore",
      });
    git("init");
    git("branch", "-M", "main");
    await writeFile(join(dir, "README.md"), "seed\n");
    git("add", "README.md");
    git("commit", "-m", "seed");
    return dir;
  }

  async function seedClosedWorkspaceOnDoneTask() {
    const { companyId, userId } = await seedCompany();
    const repoDir = await createGitRepo();
    const projectId = randomUUID();
    await db.insert(projects).values({
      id: projectId,
      companyId,
      name: "Disconnect project",
      status: "in_progress",
    });
    const projectWorkspaceId = randomUUID();
    await db.insert(projectWorkspaces).values({
      id: projectWorkspaceId,
      companyId,
      projectId,
      name: "Primary",
      sourceType: "local_path",
      cwd: repoDir,
      isPrimary: true,
    });
    const issueId = randomUUID();
    const workspaceId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      projectId,
      title: "Finished task",
      status: "done",
      priority: "medium",
      responsibleUserId: userId,
      issueNumber: 1,
    });
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      projectId,
      projectWorkspaceId,
      sourceIssueId: issueId,
      mode: "isolated_workspace",
      strategyType: "project_primary",
      name: "reopen-workspace",
      status: "archived",
      providerType: "local_fs",
      cwd: repoDir,
      baseRef: "main",
      branchName: "main",
      closedAt: new Date(),
      cleanupReason: "issue_terminal",
      cleanupEligibleAt: new Date(),
      metadata: { [EXECUTION_WORKSPACE_LIFECYCLE_GENERATION_METADATA_KEY]: 1 },
    });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    return { companyId, userId, issueId, workspaceId, repoDir };
  }

  async function readWorkspace(workspaceId: string) {
    return db
      .select()
      .from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, workspaceId))
      .then((rows) => rows[0] ?? null);
  }

  async function sendCommentAndDisconnectDuringRecoveryLookup(issueId: string) {
    const closeId = randomUUID();
    const closePromise = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        responseCloseWaiters.delete(closeId);
        reject(new Error("timed out waiting for the server response to close"));
      }, 15_000);
      responseCloseWaiters.set(closeId, () => {
        clearTimeout(timer);
        resolve();
      });
    });

    // Keep one gate row visible to the policy so the SELECT evaluates the gate.
    const row = await db.insert(issueRecoveryActions).values({
      companyId: (await db.select({ companyId: issues.companyId }).from(issues).where(eq(issues.id, issueId)))[0]!.companyId,
      sourceIssueId: issueId,
      kind: "stalled_work",
      cause: "stalled_work",
      status: "active",
      ownerType: "board",
      nextAction: "none",
      fingerprint: `gate-${randomUUID()}`,
      resolutionNote: "gate row",
    }).returning({ id: issueRecoveryActions.id });

    const reserved = await db.$client.reserve();
    let lockHeld = false;
    try {
      await reserved`select pg_advisory_lock(${recoveryLookupGateKey})`;
      lockHeld = true;

      const target = new URL(`/api/issues/${issueId}/comments`, baseUrl);
      const clientRequest = http.request({
        method: "POST",
        hostname: target.hostname,
        port: target.port,
        path: target.pathname,
        headers: {
          "content-type": "application/json",
          "x-test-response-close-id": closeId,
        },
      });
      clientRequest.on("error", () => undefined);
      clientRequest.end(JSON.stringify({ body: "This comment leaves the task terminal." }));

      await expect
        .poll(
          async () => {
            const rows = await db.execute(
              sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and objid = ${recoveryLookupGateKey} and not granted limit 1`,
            );
            return rows.length;
          },
          { timeout: 15_000, interval: 25 },
        )
        .toBeGreaterThan(0);

      // A real client disconnect while the route is parked in the lookup.
      clientRequest.destroy();
      await closePromise;
      await reserved`select pg_advisory_unlock(${recoveryLookupGateKey})`;
      lockHeld = false;
      reserved.release();

      // The route continues after the lookup returns and saves the comment on
      // the still-terminal task.
      await expect
        .poll(
          async () => {
            const comments = await db
              .select({ id: issueComments.id })
              .from(issueComments)
              .where(eq(issueComments.issueId, issueId));
            return comments.length;
          },
          { timeout: 15_000, interval: 25 },
        )
        .toBe(1);
    } finally {
      if (lockHeld) await reserved`select pg_advisory_unlock(${recoveryLookupGateKey})`.catch(() => undefined);
      reserved.release();
      await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, row[0]!.id)).catch(() => undefined);
    }
  }

  it("clears the reopen-pending flag so the terminal reaper archives the workspace", async () => {
    const { issueId, workspaceId } = await seedClosedWorkspaceOnDoneTask();

    await sendCommentAndDisconnectDuringRecoveryLookup(issueId);

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue?.status).toBe("done");
    await expect
      .poll(async () => metadataHasReopenPendingConsumption((await readWorkspace(workspaceId))?.metadata ?? null), {
        timeout: 5_000,
        interval: 25,
      })
      .toBe(false);

    const sweep = await executionWorkspaceService(db, { workspaceReaperCooldownDays: 0 }).sweepTerminalWorkspaces();
    expect(sweep).toMatchObject({ archived: 1 });
    expect((await readWorkspace(workspaceId))?.status).toBe("archived");
  }, 60_000);

  it("clears the reopen-pending flag so the archive route accepts the workspace", async () => {
    const { issueId, workspaceId } = await seedClosedWorkspaceOnDoneTask();

    await sendCommentAndDisconnectDuringRecoveryLookup(issueId);

    await expect
      .poll(async () => metadataHasReopenPendingConsumption((await readWorkspace(workspaceId))?.metadata ?? null), {
        timeout: 5_000,
        interval: 25,
      })
      .toBe(false);

    const response = await request(app)
      .patch(`/api/execution-workspaces/${workspaceId}`)
      .send({ status: "archived" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await readWorkspace(workspaceId))?.status).toBe("archived");
  }, 60_000);
});
