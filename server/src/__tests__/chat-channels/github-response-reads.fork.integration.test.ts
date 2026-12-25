import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, chatActions, chatConversations, chatDeliveries, chatEndpointResources, chatEndpoints, chatExternalPrincipals,
  chatGitHubConfigurations, chatMessageLinks, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
  toolApplications, toolConnections,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../helpers/embedded-postgres.js";

// Fork: the statements that look for GitHub response requests must read the requests they can act on, not every chat
// action there is. The real server runs as its own process over a seeded database, and its registered workers do the
// work. What they decided is read back from the rows, and what each statement read from pg_stat_statements.
// A search for one pull request must reach its conversation by the number, not by every conversation's thread id.

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
const HISTORY = 20_000;
const OLD_CONVERSATIONS = 400;
// Conversations with one request each that a status notice settled, as most requests on a server are. Both sweeps
// still take those, so a search for one pull request starts at the conversations.
const NOTICE_CONVERSATIONS = 5_000;
const NUMBER_SEARCH_BUFFER_BOUND = 100;
// Mean buffers for each call, over every table the statement touches. A walk of the history reads thousands.
const BUFFER_BOUND = 600;
// heartbeat_runs_<name>: indexes the schema declares that a serving database has had to drop.
const OPTIONAL_RUN_INDEXES = ["company_active_status_created_idx", "company_agent_created_id_idx", "company_bound_issue_updated_idx",
  "company_context_issue_created_idx", "company_cost_pending_idx", "company_ctx_issue_secret_redactions_idx",
  "company_late_receipt_pending_idx", "company_legacy_issue_secret_redactions_idx", "company_live_recovery_action_idx",
  "company_retry_of_active_idx", "legacy_interrupt_queue_idx", "native_succeeded_unpresented_idx",
  "secret_redaction_ctx_issue_idx", "secret_redaction_paperclip_issue_idx"];

type Request = { name: string; status: string; result: Record<string, unknown>; deliveryId: string; actionId: string };

const MODES = [
  { database: "the schema as migrated, default plans", dropRunIndexes: false, forceGeneric: false },
  { database: "fewer run indexes, forced generic plans", dropRunIndexes: true, forceGeneric: true },
];
type Seeded = { companyId: string; endpointId: string; resourceId: string };

/** For the enclosing suite: a seeded database of its own, and the real server over it. */
function serverOverSeededDatabase({ dropRunIndexes, forceGeneric }: (typeof MODES)[number],
  moreHistory?: (db: ReturnType<typeof createDb>, seeded: Seeded) => Promise<void>) {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  const output: string[] = [];
  const requests: Request[] = [];
  const at = (msAgo: number) => new Date(Date.now() - msAgo);
  const settledAt = at(3_600_000).toISOString();

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), applicationId = randomUUID(), connectionId = randomUUID();
    const endpointId = randomUUID(), resourceId = randomUUID(), principalId = randomUUID(), sponsor = "sponsor-user";
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: "MUC" });
    await db.insert(companyMemberships).values({ companyId, principalId: sponsor, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "process" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "GitHub", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub", uid: connectionId,
      transport: "chat_sdk", connectionPurpose: "channel", enabled: true, status: "active" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github", publicId: endpointId,
      assignedAgentId: agentId, status: "active", allowUnlinkedPeople: true });
    await db.insert(chatGitHubConfigurations).values({ endpointId, companyId, updatedByUserId: sponsor, configuration: {
      toolsEnabled: true, memberAccess: "all_linked", people: [{ githubUserId: "42", kind: "guest", sponsorUserId: sponsor }],
    } as never });
    await db.insert(chatExternalPrincipals).values({ id: principalId, companyId, provider: "github", providerAccountId: "1",
      externalId: "42", displayName: "octocat" });
    await db.insert(chatEndpointResources).values({ id: resourceId, companyId, endpointId, type: "repository",
      providerResourceId: "synthetic/repository", label: "synthetic/repository", enabled: true, availability: "available",
      metadata: { providerRepositoryId: "42" } });

    let pull = 0;
    async function conversation() {
      const issueId = randomUUID(), conversationId = randomUUID();
      pull += 1;
      await db.insert(issues).values({ id: issueId, companyId, title: `Pull ${pull}`, status: "in_review", assigneeAgentId: agentId });
      await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, resourceId, issueId,
        externalConversationId: `pull-${pull}`, externalThreadId: `github:synthetic/repository:${pull}`, externalLabel: `#${pull}` });
      return { issueId, conversationId };
    }
    async function request(name: string, where: { issueId: string; conversationId: string }, options: {
      createdMsAgo: number; status?: string; result: Record<string, unknown>; runMsAgo?: number;
    }) {
      const deliveryId = randomUUID(), commentId = randomUUID(), actionId = randomUUID(), status = options.status ?? "processed";
      await db.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, conversationId: where.conversationId,
        principalId, providerEventId: deliveryId, deduplicationKey: deliveryId, eventKind: "message", state: "processed",
        normalizedEvent: {}, createdAt: at(options.createdMsAgo) });
      await db.insert(issueComments).values({ id: commentId, companyId, issueId: where.issueId, authorUserId: sponsor, body: name });
      await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId: where.conversationId, deliveryId,
        commentId, providerMessageId: commentId, direction: "inbound" });
      if (options.runMsAgo !== undefined) {
        await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded", createdAt: at(options.runMsAgo),
          finishedAt: at(options.runMsAgo), contextSnapshot: { issueId: where.issueId, wakeCommentId: commentId } });
      }
      await db.insert(chatActions).values({ id: actionId, companyId, endpointId, deliveryId, conversationId: where.conversationId,
        principalId, kind: "github_response_comment", providerActionId: `github_response:${deliveryId}`, status,
        payload: { agentId }, result: options.result });
      const made = { name, status, result: options.result, deliveryId, actionId };
      requests.push(made);
      return made;
    }

    // The first pull request has a newer request, so its older one settles with no call to GitHub. The status notice
    // has none: replacing it needs a write to GitHub, and this database holds no GitHub credential, so it is retried.
    const open = await conversation();
    await request("open, its run ended without a reply", open, { createdMsAgo: 600_000, runMsAgo: 500_000,
      result: { final: false, code: "deferred_until_result", versionAt: at(600_000).toISOString() } });
    await request("open: the newer request", open, { createdMsAgo: 60_000, result: { final: false } });
    const notice = await conversation();
    await request("status notice, then a later run", notice, { createdMsAgo: 7_200_000, runMsAgo: 500_000,
      result: { id: "1001", url: "https://example.invalid/1001", final: true, statusNotice: true, versionAt: settledAt } });
    for (const [name, status, result] of [
      ["published reply, then a later run", "processed", { id: "1002", final: true, statusNotice: false, versionAt: settledAt }],
      ["final without a version, then a later run", "processed", { final: true }],
      ["cancelled, then a later run", "cancelled", { final: true }],
    ] as const) {
      await request(name, await conversation(), { createdMsAgo: 7_200_000, runMsAgo: 500_000, status, result: { ...result } });
    }

    // What a sweep must not read: other kinds of chat action, and replies published long ago.
    await db.execute(sql`with old as (
        select n, gen_random_uuid() as issue_id, gen_random_uuid() as conversation_id from generate_series(1, ${OLD_CONVERSATIONS}) n
      ), tasks as (
        insert into issues (id, company_id, title, status) select issue_id, ${companyId}, 'Old ' || n, 'done' from old
      ), conversations as (
        insert into chat_conversations (id, company_id, endpoint_id, issue_id, external_conversation_id, external_label, state)
        select conversation_id, ${companyId}, ${endpointId}, issue_id, 'old-' || n, 'old', 'completed' from old
      )
      insert into chat_deliveries (company_id, endpoint_id, conversation_id, provider_event_id, deduplication_key, event_kind, normalized_event, state)
      select ${companyId}, ${endpointId}, old.conversation_id, 'old-' || g, 'old-' || g, 'message', '{}'::jsonb, 'processed'
      from generate_series(1, ${HISTORY}) g join old on old.n = 1 + g % ${OLD_CONVERSATIONS}`);
    await db.execute(sql`insert into chat_actions (company_id, endpoint_id, delivery_id, conversation_id, kind, provider_action_id, status, result)
      select company_id, endpoint_id, id, conversation_id, 'github_response_comment', 'github_response:' || id, 'processed',
        jsonb_build_object('final', true, 'statusNotice', false, 'versionAt', ${settledAt}::text, 'url', repeat('x', 200))
      from chat_deliveries where deduplication_key like 'old-%'`);
    await db.execute(sql`insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload, result)
      select ${companyId}, ${endpointId}, 'github_review_publication', 'history-' || n, 'processed',
        jsonb_build_object('session', jsonb_build_object('issueId', gen_random_uuid()::text), 'body', repeat('x', 300)),
        jsonb_build_object('final', true)
      from generate_series(1, ${HISTORY}) n`);
    return { companyId, endpointId, resourceId };
  }

  const resultOf = async (request: Request) => {
    const rows = await db.execute(sql`select status, result - 'terminalWaitKey' as result from chat_actions where id = ${request.actionId}`);
    return (rows as unknown as Array<{ status: string; result: Record<string, unknown> }>)[0]!;
  };
  const named = (name: string) => requests.find(request => request.name === name)!;

  /** What each matching statement of the server read, from the database's own counters. */
  const statements = async (match: ReturnType<typeof sql>) => (await db.execute(sql`
    select calls::int as calls, ((shared_blks_hit + shared_blks_read) / calls)::int as buffers
    from pg_stat_statements where dbid = (select oid from pg_database where datname = current_database())
      and calls > 0 and query not like 'EXPLAIN%' and ${match}`)) as unknown as Array<{ calls: number; buffers: number }>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("github-response-reads-", { trackPlanning: true });
    db = createDb(database.connectionString);
    const seeded = await seed();
    await moreHistory?.(db, seeded);
    if (dropRunIndexes) for (const index of OPTIONAL_RUN_INDEXES) await db.execute(sql.raw(`drop index if exists heartbeat_runs_${index}`));
    if (forceGeneric) await db.execute(sql.raw("alter database paperclip set plan_cache_mode = force_generic_plan"));
    await db.execute(sql`analyze`);
    // The helper preloads the module with planning counts. Count execution only: a new connection's first plan
    // reads thousands of catalog buffers, which the same counters would take in.
    await db.execute(sql.raw("alter database paperclip set pg_stat_statements.track_planning = off"));
    await db.execute(sql`create extension if not exists pg_stat_statements`);
    await db.execute(sql`select pg_stat_statements_reset()`);

    home = await mkdtemp(join(tmpdir(), "github-response-reads-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "github-response-reads",
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_ENABLED: "false",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${output.slice(-40).join("\n")}`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${output.slice(-40).join("\n")}`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 400));
          if (output.length > 400) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
  }, 300_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  return { db: () => db, resultOf, named, statements };
}

describe.each(MODES)("GitHub response request reads on a real server process: $database", (mode) => {
  const { db, resultOf, named, statements } = serverOverSeededDatabase(mode);

  it("acts on the same requests while reading only the ones it can still act on", async () => {
    // The workers start with the server. Wait for the two requests that are due: one settles, one is put off.
    await expect.poll(async () => (await resultOf(named("open, its run ended without a reply"))).result.code,
      { timeout: 90_000 }).toBe("status_superseded");
    const notice = named("status notice, then a later run");
    await expect.poll(async () => (await resultOf(notice)).result.revisitAttempts, { timeout: 90_000 }).toBe(1);
    // One snapshot of the row: the worker writes the next try and updated_at together, so no test clock is involved.
    const [putOff] = await db().execute(sql`select status, result - 'terminalWaitKey' as result, updated_at from chat_actions
      where id = ${notice.actionId}`) as unknown as Array<{ status: string; result: Record<string, unknown>; updated_at: string | Date }>;
    expect({ status: putOff!.status, result: putOff!.result }).toEqual({ status: "processed",
      result: { ...notice.result, revisitAttempts: 1, revisitAfter: expect.any(String) } });
    expect(Date.parse(String(putOff!.result.revisitAfter))).toBeGreaterThan(new Date(putOff!.updated_at).getTime());
    // Every other request keeps its status and result: the newer one, and the three a sweep must not take.
    for (const name of ["open: the newer request", "published reply, then a later run", "final without a version, then a later run",
      "cancelled, then a later run"]) {
      expect(await resultOf(named(name)), name).toEqual({ status: named(name).status, result: named(name).result });
    }

    const sweeps = await statements(sql`query like '%latest_issue_run%' and query like '%"chat_actions"%'`);
    const lookups = await statements(sql`query like 'select "chat_actions"."id" from "chat_actions" inner join "chat_deliveries"%' and query like '%"chat_deliveries"."created_at" >%'`);
    expect(sweeps.length, "sweep statements seen").toBeGreaterThan(0);
    expect(lookups.length, "newer-request lookups seen").toBeGreaterThan(0);
    for (const [label, rows] of [["sweep", sweeps], ["newer-request lookup", lookups]] as const) {
      for (const row of rows) expect.soft(row.buffers, `${label}: ${row.buffers} buffers a call over ${row.calls} calls`).toBeLessThan(BUFFER_BOUND);
    }
    console.log(`buffers a call: sweep ${sweeps.map(row => `${row.buffers} (${row.calls} calls)`).join(", ")}; lookup ${lookups.map(row => `${row.buffers} (${row.calls} calls)`).join(", ")}`);
  }, 240_000);
});

async function statusNoticeHistory(db: ReturnType<typeof createDb>, { companyId, endpointId, resourceId }: Seeded) {
  await db.execute(sql`with history as (
      select n, gen_random_uuid() as issue_id, gen_random_uuid() as conversation_id from generate_series(1, ${NOTICE_CONVERSATIONS}) n
    ), tasks as (
      insert into issues (id, company_id, title, status) select issue_id, ${companyId}, 'Noticed ' || n, 'done' from history
    ), conversations as (
      insert into chat_conversations (id, company_id, endpoint_id, resource_id, issue_id, external_conversation_id,
        external_thread_id, external_label, state)
      select conversation_id, ${companyId}, ${endpointId}, ${resourceId}, issue_id, 'noticed-' || n,
        'github:synthetic/repository:' || (1000 + n), 'noticed', 'completed' from history
    )
    insert into chat_deliveries (company_id, endpoint_id, conversation_id, provider_event_id, deduplication_key, event_kind, normalized_event, state)
    select ${companyId}, ${endpointId}, conversation_id, 'noticed-' || n, 'noticed-' || n, 'message', '{}'::jsonb, 'processed'
    from history`);
  await db.execute(sql`insert into chat_actions (company_id, endpoint_id, delivery_id, conversation_id, kind, provider_action_id, status, result)
    select company_id, endpoint_id, id, conversation_id, 'github_response_comment', 'github_response:' || id, 'processed',
      jsonb_build_object('final', true, 'statusNotice', true, 'versionAt', (now() - interval '1 hour')::text, 'url', repeat('x', 200))
    from chat_deliveries where deduplication_key like 'noticed-%'`);
}

describe.each(MODES)("GitHub response sweeps for one pull request on a real server process: $database", (mode) => {
  const { db, statements } = serverOverSeededDatabase(mode, statusNoticeHistory);

  it("finds the conversation by the repository and number index", async () => {
    // Releasing a publication lease wakes both sweeps for that one repository and number. The sweep of unfinished
    // acknowledgements starts from their own small index; the terminal sweep has to start at the conversation.
    const byNumber = sql`query ~ 'external_thread_id"[[:space:]]+from \\$[0-9]+\\) = \\$'`;
    const searches = () => statements(byNumber);
    const terminal = () => statements(sql`${byNumber} and query like '%latest_issue_run%'`);
    await expect.poll(async () => (await searches()).length, { timeout: 90_000 }).toBeGreaterThanOrEqual(2);
    await expect.poll(async () => (await terminal()).length, { timeout: 90_000 }).toBeGreaterThanOrEqual(1);
    const rows = await searches();
    for (const row of rows) {
      expect.soft(row.buffers, `${row.buffers} buffers a call over ${row.calls} calls`).toBeLessThan(NUMBER_SEARCH_BUFFER_BOUND);
    }
    console.log(`buffers a call: search by number ${rows.map(row => `${row.buffers} (${row.calls} calls)`).join(", ")}`);
    // The index's own counter: only a statement with the same expression can seek with it.
    const calls = (await terminal()).reduce((sum, row) => sum + row.calls, 0);
    await expect.poll(async () => Number((await db().execute(sql`select idx_scan from pg_stat_user_indexes
      where indexrelname = 'chat_conversations_github_number_idx'`) as unknown as Array<{ idx_scan: string }>)[0]?.idx_scan ?? 0),
    { timeout: 30_000 }).toBeGreaterThanOrEqual(calls);
  }, 240_000);
});
