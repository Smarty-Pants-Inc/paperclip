import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash, generateKeyPairSync, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import type { AddressInfo, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, chatActions, chatConversations, chatDeliveries, chatEndpointResources, chatEndpoints, chatExternalPrincipals,
  chatGitHubConfigurations, chatMessageLinks, companies, companyMemberships, companySecretBindings, createDb, heartbeatRuns,
  issueComments, issues, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
  toolProfileBindings, toolProfileEntries, toolProfiles,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../helpers/embedded-postgres.js";

// Fork: a GitHub request that a status notice settled stays settled. When a newer request is on the same pull request
// and a later run of the settled one ends, the sweep reads the request once for that run, not again at every pass. The
// real server runs as its own process. GitHub is a local stand-in that the server reaches over TLS through its ordinary
// HTTPS proxy setting, so nothing in the server is replaced. What a person sees is every write the stand-in receives.

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
const BOT = "review-bot[bot]";
const THREAD = "github:synthetic/repository:1";
const ENDED = "This turn ended without publishing a final response. See the Paperclip task for details.";
// heartbeat_runs_<name>: indexes the schema declares that a serving database has had to drop.
const OPTIONAL_RUN_INDEXES = ["company_active_status_created_idx", "company_agent_created_id_idx", "company_bound_issue_updated_idx",
  "company_context_issue_created_idx", "company_cost_pending_idx", "company_ctx_issue_secret_redactions_idx",
  "company_late_receipt_pending_idx", "company_legacy_issue_secret_redactions_idx", "company_live_recovery_action_idx",
  "company_retry_of_active_idx", "legacy_interrupt_queue_idx", "native_succeeded_unpresented_idx",
  "secret_redaction_ctx_issue_idx", "secret_redaction_paperclip_issue_idx"];
const MODES = [
  { database: "the schema as migrated, default plans", dropRunIndexes: false, forceGeneric: false },
  { database: "fewer run indexes, forced generic plans", dropRunIndexes: true, forceGeneric: true },
];

type Write = { on: number; call: string; body: string };

/** The GitHub comment calls of one bot, behind a CONNECT proxy that ends TLS with a certificate of its own. */
async function startGitHub(home: string) {
  const openssl = (...args: string[]) => execFileSync("openssl", args, { cwd: home, stdio: "ignore" });
  openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem", "-days", "1", "-subj", "/CN=test authority",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign");
  openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", "/CN=api.github.com");
  await writeFile(join(home, "leaf.ext"), "subjectAltName=DNS:api.github.com\nextendedKeyUsage=serverAuth\n");
  openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-out", "leaf.pem",
    "-days", "1", "-extfile", "leaf.ext");

  const comments = new Map<number, { on: number; id: number; body: string; html_url: string; user: { login: string } }>();
  const writes: Write[] = [];
  const unexpected: string[] = [];
  async function handle(request: IncomingMessage, response: ServerResponse) {
    let text = "";
    for await (const chunk of request) text += chunk;
    const url = new URL(request.url!, "https://api.github.com");
    const call = `${request.method} ${url.pathname}`;
    const reply = (status: number, body: unknown) =>
      response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    const one = /^\/repos\/synthetic\/repository\/issues\/comments\/([0-9]+)$/.exec(url.pathname);
    if (call === "POST /app/installations/7/access_tokens")
      return reply(201, { token: randomUUID(), expires_at: new Date(Date.now() + 3_600_000).toISOString() });
    const list = /^\/repos\/synthetic\/repository\/issues\/([0-9]+)\/comments$/.exec(url.pathname);
    if (list) {
      const on = Number(list[1]);
      if (request.method === "GET") return reply(200, [...comments.values()].filter(comment => comment.on === on));
      const id = 1000 + comments.size + 1;
      const made = { on, id, body: String(JSON.parse(text).body), html_url: `https://github.invalid/comment/${id}`, user: { login: BOT } };
      comments.set(id, made);
      writes.push({ on, call: `POST comment ${id}`, body: made.body });
      return reply(201, made);
    }
    const found = one ? comments.get(Number(one[1])) : undefined;
    if (found && request.method === "GET") return reply(200, found);
    if (found && request.method === "PATCH") {
      found.body = String(JSON.parse(text).body);
      writes.push({ on: found.on, call: `PATCH comment ${found.id}`, body: found.body });
      return reply(200, found);
    }
    unexpected.push(call);
    return reply(404, {});
  }
  const tls = createHttpsServer({ key: await readFile(join(home, "leaf.key")), cert: await readFile(join(home, "leaf.pem")) },
    (request, response) => void handle(request, response));
  const sockets = new Set<Socket>();
  const proxy = createHttpServer((request, response) => { unexpected.push(`${request.method} ${request.url}`); response.writeHead(502).end(); });
  proxy.on("connect", (request, socket: Socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    if (request.url !== "api.github.com:443") return void socket.end("HTTP/1.1 403 Forbidden\r\n\r\n");
    socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
    tls.emit("connection", socket);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  return {
    url: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    authority: join(home, "ca.pem"), writes, unexpected,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => proxy.close(() => resolve()));
    },
  };
}

describe.each(MODES)("a settled GitHub request on a real server process: $database", ({ dropRunIndexes, forceGeneric }) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let github: Awaited<ReturnType<typeof startGitHub>>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  const output: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID(), applicationId = randomUUID(), connectionId = randomUUID();
  const endpointId = randomUUID(), resourceId = randomUUID(), principalId = randomUUID(), sponsor = "sponsor-user";

  type Conversation = { issueId: string; conversationId: string };
  type Request = Conversation & { deliveryId: string; commentId: string; actionId: string };
  const pull: Conversation = { issueId: randomUUID(), conversationId: randomUUID() };
  async function conversation({ issueId, conversationId }: Conversation, externalThreadId: string) {
    await db.insert(issues).values({ id: issueId, companyId, title: externalThreadId, status: "in_review", assigneeAgentId: agentId });
    await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, resourceId, issueId,
      externalConversationId: externalThreadId, externalThreadId, externalLabel: externalThreadId });
  }

  async function seed() {
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: "MUC" });
    await db.insert(companyMemberships).values({ companyId, principalId: sponsor, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "process" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "GitHub", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub", uid: connectionId,
      transport: "chat_sdk", connectionPurpose: "channel", enabled: true, status: "active" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github", publicId: endpointId,
      assignedAgentId: agentId, status: "active", allowUnlinkedPeople: true, botUsername: BOT, botExternalId: "111" });
    await db.insert(chatGitHubConfigurations).values({ endpointId, companyId, updatedByUserId: sponsor, configuration: {
      toolsEnabled: true, memberAccess: "all_linked", people: [{ githubUserId: "42", kind: "guest", sponsorUserId: sponsor }],
      defaults: {}, repositories: {},
    } as never });
    await db.insert(chatExternalPrincipals).values({ id: principalId, companyId, provider: "github", providerAccountId: "1",
      externalId: "42", displayName: "octocat" });
    await db.insert(chatEndpointResources).values({ id: resourceId, companyId, endpointId, type: "repository",
      providerResourceId: "synthetic/repository", label: "synthetic/repository", enabled: true, availability: "available",
      metadata: { providerRepositoryId: "42" } });
    await conversation(pull, THREAD);
    // The bot's comment tools, as turning its tools on stores them: a run's progress reply needs them.
    for (const name of ["comment", "update_comment"]) {
      await db.insert(toolCatalogEntries).values({ companyId, applicationId, connectionId, entryKind: "tool",
        name: `github_bot:${name}`, toolName: name, title: name, description: name, inputSchema: { type: "object" },
        riskLevel: "write", isWrite: true, versionHash: name, schemaHash: name, status: "active",
        reviewedByUserId: sponsor, reviewedAt: new Date() });
    }
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId, createdByUserId: sponsor });
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `github-bot:${endpointId}`, name: "GitHub bot",
      defaultAction: "deny", status: "active" }).returning();
    await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "connection", connectionId, effect: "include" });
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId,
      createdByUserId: sponsor });
  }

  /** One accepted request, acknowledged and waiting for its result. */
  async function request(name: string, where = pull, providerMessageId?: string): Promise<Request> {
    const { issueId, conversationId } = where;
    const deliveryId = randomUUID(), commentId = randomUUID(), actionId = randomUUID(), createdAt = new Date();
    await db.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, conversationId, principalId,
      providerEventId: deliveryId, deduplicationKey: deliveryId, eventKind: "message", state: "processed", normalizedEvent: {}, createdAt });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: sponsor, body: name });
    await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, deliveryId, commentId,
      providerMessageId: providerMessageId ?? commentId, direction: "inbound" });
    await db.insert(chatActions).values({ id: actionId, companyId, endpointId, deliveryId, conversationId, principalId,
      kind: "github_response_comment", providerActionId: `github_response:${deliveryId}`, status: "processed",
      payload: { agentId, botExternalId: "111" },
      result: { final: false, code: "deferred_until_result", versionAt: createdAt.toISOString() } });
    return { ...where, deliveryId, commentId, actionId };
  }
  async function run(of: Request, status: "running" | "succeeded") {
    const id = randomUUID(), now = new Date();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, status, createdAt: now, updatedAt: now,
      finishedAt: status === "succeeded" ? now : null, contextSnapshot: { issueId: of.issueId, wakeCommentId: of.commentId } });
    return id;
  }
  /** What a committing server sends: the queue and the request its hint is about. */
  const notify = (topic: string, hint?: Record<string, string>) => db.execute(sql`select pg_notify('paperclip_work_v1', ${
    JSON.stringify({ version: 1, origin: "settled-request-test", topic, ...(hint ? { hints: [JSON.stringify(hint)] } : {}) })})`);
  const sweep = (of: Request) => notify("chat-github-terminal-responses", { companyId, deliveryId: of.deliveryId });
  const resultOf = async (actionId: string) => (await db.select({ status: chatActions.status, result: chatActions.result })
    .from(chatActions).where(eq(chatActions.id, actionId)))[0]!;
  const calls = async (match: ReturnType<typeof sql>) => Number((await db.execute(sql`select coalesce(sum(calls), 0)::int as calls
    from pg_stat_statements where dbid = (select oid from pg_database where datname = current_database())
      and query not like 'EXPLAIN%' and ${match}`) as unknown as Array<{ calls: number }>)[0]!.calls);
  const lookups = () => calls(sql`query like 'select "chat_actions"."id" from "chat_actions" inner join "chat_deliveries"%'
    and query like '%"chat_deliveries"."created_at" >%'`);
  const sweeps = () => calls(sql`query like '%latest_issue_run%' and query like 'select %'`);
  const resetCounts = () => db.execute(sql`select pg_stat_statements_reset()`);

  /** The server settles a request on an issue of its own, in a sweep later than any before this call. An issue has no
   * newer-request lookup, so it adds nothing to the count. */
  let issueNumber = 1;
  async function laterSweep() {
    const where = { issueId: randomUUID(), conversationId: randomUUID() };
    issueNumber += 1;
    await conversation(where, `github:synthetic/repository:issue:${issueNumber}`);
    const marker = await request("sweep marker", where);
    await run(marker, "succeeded");
    await sweep(marker);
    await expect.poll(async () => (await resultOf(marker.actionId)).result?.final, { timeout: 90_000 }).toBe(true);
  }
  /** A later run of a settled request has ended. Ask for that request again before each of three later sweeps, and
   * count what the server did: the newer-request lookups, and its claims of the pull request's publication lease,
   * which it takes each time it works on a request there. */
  async function laterRunEnds(of: Request) {
    await db.execute(sql`truncate test_lease_claims`);
    await db.execute(sql`select pg_stat_statements_reset()`);
    await run(of, "succeeded");
    for (let pass = 0; pass < 3; pass++) {
      await sweep(of);
      await laterSweep();
    }
    const [claimed] = await db.execute(sql`select count(*)::int as claims from test_lease_claims
      where lease_key = 'github-publication:42:1'`) as unknown as Array<{ claims: number }>;
    return { lookups: await lookups(), claims: claimed!.claims };
  }

  /** The writes, with each hidden marker named and each version time left out. */
  function seen(names: Record<string, Request>) {
    const marker = (kind: string, subject: string) => `<!-- ${kind}:${createHash("sha256").update(`${companyId}:${endpointId}:${subject}`).digest("hex")} -->`;
    return github.writes.filter(write => write.on === 1).map(write => {
      let body = write.body.replaceAll(marker("paperclip-pr-response", THREAD), "[pull request]");
      for (const [name, of] of Object.entries(names)) body = body.replaceAll(marker("paperclip-response", of.deliveryId), `[${name}]`);
      return `${write.call}\n${body.replace(/<!-- paperclip-response-version:[^ ]+ -->/g, "[version]")
        .replace("<!-- paperclip-response-kind:status -->", "[status]").replace("<!-- paperclip-response-state:final -->", "[final]")}`;
    });
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("github-settled-request-", { trackPlanning: true });
    db = createDb(database.connectionString);
    await seed();
    if (dropRunIndexes) for (const index of OPTIONAL_RUN_INDEXES) await db.execute(sql.raw(`drop index if exists heartbeat_runs_${index}`));
    if (forceGeneric) await db.execute(sql.raw("alter database paperclip set plan_cache_mode = force_generic_plan"));
    await db.execute(sql.raw("alter database paperclip set pg_stat_statements.track_planning = off"));
    await db.execute(sql`create extension if not exists pg_stat_statements`);
    // A released lease's row is deleted, so the test keeps its own note of each claim.
    await db.execute(sql`create table test_lease_claims (lease_key text not null)`);
    await db.execute(sql`create function test_note_lease_claim() returns trigger language plpgsql as
      $$ begin insert into test_lease_claims values (new.lease_key); return new; end $$`);
    await db.execute(sql`create trigger test_note_lease_claim after insert on chat_endpoint_leases
      for each row execute function test_note_lease_claim()`);

    home = await mkdtemp(join(tmpdir(), "github-settled-request-"));
    github = await startGitHub(home);
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createHttpServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    const address = new URL(database.connectionString);
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "github-settled-request",
        PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
        // Rows written after the start reach the server by notification. The long interval keeps timers out of the test.
        PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: `${address.hostname}:${address.port}`,
        HEARTBEAT_SCHEDULER_INTERVAL_MS: "3600000",
        NODE_USE_ENV_PROXY: "1", HTTPS_PROXY: github.url, NO_PROXY: "127.0.0.1,localhost", NODE_EXTRA_CA_CERTS: github.authority,
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${output.slice(-40).join("\n")}`)), 180_000);
      child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${output.slice(-40).join("\n")}`)); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 600));
          if (output.length > 400) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    // The App's credentials, saved through the server so that it encrypts them.
    const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs1", format: "pem" });
    const refs: Array<{ secretId: string; configPath: string; versionSelector: "latest" }> = [];
    for (const [key, value] of [["appId", "111"], ["privateKey", String(privateKey)], ["installationId", "7"]]) {
      const response = await fetch(`http://127.0.0.1:${port}/api/companies/${companyId}/secrets`, { method: "POST",
        headers: { "content-type": "application/json" }, body: JSON.stringify({ name: `github ${key}`, value }) });
      expect(response.status, await response.clone().text()).toBe(201);
      const { id } = await response.json() as { id: string };
      refs.push({ secretId: id, configPath: `credentials.${key}`, versionSelector: "latest" });
      await db.insert(companySecretBindings).values({ companyId, secretId: id, targetType: "tool_connection",
        targetId: connectionId, configPath: `credentials.${key}`, versionSelector: "latest" });
    }
    await db.update(toolConnections).set({ credentialSecretRefs: refs }).where(eq(toolConnections.id, connectionId));
  }, 300_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await github?.close();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
  }, 120_000);

  it("is read once for each later run, and posts what it posted before", async () => {
    // The first request's run ends with no reply: the server posts its status notice, which settles the request.
    const first = await request("first");
    await run(first, "succeeded");
    await sweep(first);
    await expect.poll(async () => (await resultOf(first.actionId)).result, { timeout: 90_000 })
      .toMatchObject({ final: true, statusNotice: true });

    // A newer request arrives, then later runs of the first one end.
    const newer = await request("newer");
    const found = [await laterRunEnds(first), await laterRunEnds(first)];
    console.log(`after each later run of the settled request, over three sweeps: ${JSON.stringify(found)}`);
    expect.soft(found[0], "the first later run is read exactly once").toEqual({ lookups: 1, claims: 1 });
    expect.soft(found[1], "a still later run is read exactly once").toEqual({ lookups: 1, claims: 1 });
    expect(seen({ first, newer })).toHaveLength(1);

    // A still later run of the first request reports progress while the newer one has posted nothing yet.
    const working = await run(first, "running");
    const publication = randomUUID(), progress = { body: "Still working on the first request.", idempotencyKey: "progress-1" };
    await db.insert(chatActions).values({ id: publication, companyId, endpointId, conversationId: first.conversationId, principalId,
      deliveryId: first.deliveryId, kind: "github_review_publication", providerActionId: "publication:progress-1", status: "received",
      payload: { version: 1, operation: "update_comment", toolName: "update_comment", parameters: progress, ...progress,
        runtimeGeneration: 0, session: { companyId, agentId, issueId: first.issueId, runId: working } } });
    await notify("chat-github-publications");
    await expect.poll(async () => (await resultOf(publication)).status, { timeout: 90_000 }).not.toBe("received");
    const published = await resultOf(publication);
    expect.soft(published.status, JSON.stringify(published.result)).toBe("processed");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), updatedAt: new Date() })
      .where(eq(heartbeatRuns.id, working));
    await sweep(first);
    await expect.poll(async () => (await resultOf(first.actionId)).result?.final, { timeout: 90_000 }).toBe(true);

    // The newer request's run ends: its notice replaces the first one's words in the shared comment.
    await run(newer, "succeeded");
    await sweep(newer);
    await expect.poll(async () => (await resultOf(newer.actionId)).result?.final, { timeout: 90_000 }).toBe(true);

    const notice = (name: string) => `${ENDED}\n\n[pull request]\n[${name}]\n[version]\n[status]\n[final]`;
    console.log(`GitHub writes:\n${seen({ first, newer }).join("\n---\n")}`);
    expect(seen({ first, newer })).toEqual([
      `POST comment 1001\n${notice("first")}`,
      `PATCH comment 1001\n${progress.body}\n\n[pull request]\n[first]\n[version]`,
      `PATCH comment 1001\n${notice("newer")}`,
    ]);
    expect(github.unexpected).toEqual([]);
  }, 600_000);

  it.each(["overtaken", "already answered"])("stages removal of the eyes receipt once when the settled request is %s", async why => {
    const where = { issueId: randomUUID(), conversationId: randomUUID() };
    const threadId = `github:synthetic/repository:${why === "overtaken" ? 418 : 419}`, messageId = "41801";
    await conversation(where, threadId);
    const first = await request("first", where, messageId);
    // A status notice settled this delivery but its eyes reaction is still there. Check the durable
    // removal order, not the reaction worker's later decision about the original runtime.
    const { deliveryId, conversationId } = first;
    const runtimeContext = { generation: 1, credentialFingerprint: "original" };
    const githubReceipt = { botUserId: "111", reactionId: "7001" };
    await db.update(chatDeliveries).set({ normalizedEvent: { acknowledgement: { receiptReactionSupported: true }, runtimeContext } })
      .where(eq(chatDeliveries.id, deliveryId));
    await db.insert(chatActions).values({ companyId, endpointId, deliveryId, conversationId, kind: "receipt_reaction",
      providerActionId: `receipt_reaction:${deliveryId}`, status: "processed", result: { githubReceipt },
      payload: { version: 1, operation: "add", reaction: "eyes", threadId, messageId,
        runtimeGeneration: runtimeContext.generation, credentialFingerprint: runtimeContext.credentialFingerprint } });
    const versionAt = (await resultOf(first.actionId)).result!.versionAt;
    await db.update(chatActions).set({ result: { final: true, statusNotice: true, versionAt } })
      .where(eq(chatActions.id, first.actionId));
    if (why === "overtaken") await request("newer", where);
    const later = await run(first, "running");
    if (why === "already answered") await db.insert(chatActions).values({ companyId, endpointId, conversationId, deliveryId,
      kind: "github_review_publication", providerActionId: `github_publication:${later}`, status: "processed",
      payload: { operation: "comment", session: { companyId, agentId, issueId: first.issueId, runId: later } },
      result: { id: "900001", url: "https://github.com/synthetic/repository/pull/419#issuecomment-" + "900001" } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), updatedAt: new Date() }).where(eq(heartbeatRuns.id, later));
    await sweep(first);
    await expect.poll(async () => (await resultOf(first.actionId)).result?.revisitParkedAt, { timeout: 90_000 }).toEqual(expect.any(String));
    await sweep(first);
    await laterSweep();
    const actions = await db.select().from(chatActions).where(eq(chatActions.deliveryId, deliveryId));
    expect(actions.filter(action => action.kind === "receipt_reaction" && action.payload.operation === "remove"))
      .toMatchObject([{ providerActionId: `receipt_reaction_remove:${deliveryId}`, payload: { reaction: "eyes", threadId, messageId, githubReceipt } }]);
  }, 240_000);
});
