import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
vi.mock("@chat-adapter/telegram", async (importOriginal) => {
  const candidate = process.env.PAPERCLIP_TELEGRAM_STOP_ADAPTER_MODULE;
  return candidate ? import(/* @vite-ignore */ candidate) : importOriginal();
});
import { agents, chatActions, chatEndpointResources, chatGitHubReviews, heartbeatRuns, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { githubChatManagementService } from "../../services/chat-github-management.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { reviewWriterReturnService } from "../../services/chat-channels/github/review-writer-return-work.js";
import { revalidateReturn } from "../../services/chat-channels/github/review-writer-return-revalidate.js";
import { REVIEW_WRITER_RETURN_KIND } from "../../services/chat-channels/github/review-writer-return.js";
import { sealFirstTurnReviewReturn } from "../../services/native-runtime/first-turn-review-return.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// The review-writer return's database trace, end to end on real Postgres with
// only api.github.com faked. A real reviewer submission stages the return; the
// real worker drains it (lease, source, owner, recipient, readiness, the
// read-only GitHub read, admission through the real heartbeat queue); the claim
// and seal gates run inside a transaction that locks the task and the run; the
// run ends unaccepted; the worker recovers. Every statement sent is recorded at
// the driver (connection, SQL, bound values) and split into transactions per
// connection, and the trace must show:
//   - in each transaction, no statement carries the return's id before a tag
//     select set_config('paperclip.review_return', '<returnId>/<phase>', true)
//     naming it; a statement belongs to the most recent tag before it;
//   - outside transactions, no statement carries the return's id except the
//     queue's named claim reads;
//   - every statement after a tag matches that phase's checked-in shape;
//   - every bound id is this fixture's own; no token or key anywhere; the
//     finding text on no return-path statement.

const SETTING = "paperclip.review_return";
const PHASES = ["enqueue", "source", "owner", "recipient", "readiness", "mint", "freshness", "admission", "claim", "seal",
  "settle", "recovery"] as const;
type Phase = typeof PHASES[number];

/**
 * Statement shapes per phase: verb and table. A statement after a tag must
 * match one entry of its phase. The gates' continuing-authority reads (tool
 * policy, principal and link, membership, and the reviewer run's identity
 * context via chatRunSourceMessageId) appear under every gate; the task-state
 * guard's own-attempt check (ownAttemptOwnsBlock: the attempt's wake and run,
 * then the task's recovery holds) under source, owner and the read's recheck;
 * admission and claim also hold the queue's own statements after the tag
 * (wake, run, issue, runner assignments); readiness may read the return row
 * (openReviewReturnAttempt); enqueue's tail is the publication commit.
 */
const SHAPES: Record<Phase, string[]> = {
  enqueue: ["insert activity_log", "insert chat_actions", "savepoint", "select chat_actions",
    "select chat_endpoint_resources", "select chat_endpoints", "select chat_github_configurations",
    "select chat_github_reviews", "select company_secrets", "select heartbeat_runs", "select instance_settings",
    "select issues"],
  source: ["savepoint", "select agent_wakeup_requests", "select agents", "select chat_actions",
    "select chat_conversations", "select chat_endpoint_resources", "select chat_endpoints",
    "select chat_external_principals", "select chat_github_configurations", "select chat_github_reviews",
    "select chat_identity_links", "select chat_message_links", "select companies", "select company_memberships",
    "select company_secrets", "select current_setting", "select heartbeat_runs", "select issue_recovery_actions",
    "select issue_work_products", "select issues", "select pg_advisory_xact_lock_shared",
    "select principal_permission_grants", "select run_identity_contexts", "select set_config", "select tool_applications",
    "select tool_catalog_entries", "select tool_connection_installs", "select tool_connections", "select tool_policies",
    "select tool_profile_bindings", "select tool_profile_entries", "select tool_profiles"],
  owner: ["select agent_wakeup_requests", "select issue_recovery_actions", "select issue_work_products", "select issues",
    "select pg_try_advisory_xact_lock"],
  recipient: ["select agents", "select issues", "select set_config", "update chat_actions"],
  readiness: ["select chat_actions", "select environment_leases", "select heartbeat_runs", "select issue_recovery_actions",
    "select issue_relations", "select issue_tree_holds", "select issues"],
  mint: ["insert secret_access_events", "savepoint", "select agent_wakeup_requests", "select agents",
    "select chat_actions", "select chat_conversations", "select chat_endpoint_resources", "select chat_endpoints",
    "select chat_external_principals", "select chat_github_configurations", "select chat_github_reviews",
    "select chat_identity_links", "select chat_message_links", "select companies", "select company_memberships",
    "select company_secret_bindings", "select company_secret_versions", "select company_secrets", "select current_setting",
    "select heartbeat_runs", "select issue_recovery_actions", "select issue_work_products", "select issues",
    "select pg_advisory_xact_lock_shared", "select pg_try_advisory_xact_lock", "select principal_permission_grants",
    "select run_identity_contexts", "select set_config", "select tool_applications", "select tool_catalog_entries",
    "select tool_connection_installs", "select tool_connections", "select tool_policies", "select tool_profile_bindings",
    "select tool_profile_entries", "select tool_profiles"],
  freshness: ["savepoint", "select agent_wakeup_requests", "select agents", "select chat_actions",
    "select chat_conversations", "select chat_endpoint_resources", "select chat_endpoints",
    "select chat_external_principals", "select chat_github_configurations", "select chat_github_reviews",
    "select chat_identity_links", "select chat_message_links", "select companies", "select company_memberships",
    "select company_secrets", "select current_setting", "select heartbeat_runs", "select issue_recovery_actions",
    "select issue_work_products", "select issues", "select pg_advisory_xact_lock_shared",
    "select pg_try_advisory_xact_lock", "select principal_permission_grants", "select run_identity_contexts",
    "select set_config", "select tool_applications", "select tool_catalog_entries", "select tool_connection_installs",
    "select tool_connections", "select tool_policies", "select tool_profile_bindings", "select tool_profile_entries",
    "select tool_profiles"],
  admission: ["insert agent_wakeup_requests", "insert heartbeat_runs", "savepoint", "select affected",
    "select agent_task_sessions", "select agent_wakeup_requests", "select agents", "select chat_actions",
    "select chat_conversations", "select chat_endpoint_resources", "select chat_endpoints",
    "select chat_external_principals", "select chat_github_configurations", "select chat_github_reviews",
    "select chat_identity_links", "select chat_message_links", "select companies", "select company_memberships",
    "select company_secrets", "select current_setting", "select environment_leases", "select heartbeat_runs",
    "select issue_comments", "select issue_recovery_actions", "select issue_relations", "select issue_work_products",
    "select issues", "select pg_advisory_xact_lock_shared", "select pg_current_xact_id",
    "select pg_try_advisory_xact_lock", "select principal_permission_grants", "select run_identity_contexts",
    "select set_config", "select tool_applications", "select tool_catalog_entries", "select tool_connection_installs",
    "select tool_connections", "select tool_policies", "select tool_profile_bindings", "select tool_profile_entries",
    "select tool_profiles", "update agent_wakeup_requests", "update chat_actions", "update issues"],
  claim: ["savepoint", "select affected", "select agents", "select chat_actions", "select chat_conversations",
    "select chat_endpoint_resources", "select chat_endpoints", "select chat_external_principals",
    "select chat_github_configurations", "select chat_github_reviews", "select chat_identity_links",
    "select chat_message_links", "select companies", "select company_memberships", "select company_secrets",
    "select dot_runner_assignments", "select external_agent_holds", "select heartbeat_runs", "select issue_work_products",
    "select issues", "select muse_runner_assignments", "select pg_advisory_xact_lock",
    "select pg_advisory_xact_lock_shared", "select pg_current_xact_id", "select pg_try_advisory_xact_lock",
    "select principal_permission_grants", "select run_identity_contexts", "select set_config", "select tool_applications",
    "select tool_catalog_entries", "select tool_connection_installs", "select tool_connections", "select tool_policies",
    "select tool_profile_bindings", "select tool_profile_entries", "select tool_profiles", "update heartbeat_runs",
    "update issues"],
  seal: ["savepoint", "select agents", "select chat_actions", "select chat_conversations",
    "select chat_endpoint_resources", "select chat_endpoints", "select chat_external_principals",
    "select chat_github_configurations", "select chat_github_reviews", "select chat_identity_links",
    "select chat_message_links", "select companies", "select company_memberships", "select company_secrets",
    "select heartbeat_runs", "select issue_work_products", "select issues", "select pg_advisory_xact_lock_shared",
    "select pg_current_xact_id", "select pg_try_advisory_xact_lock", "select principal_permission_grants",
    "select run_identity_contexts", "select set_config", "select tool_applications", "select tool_catalog_entries",
    "select tool_connection_installs", "select tool_connections", "select tool_policies", "select tool_profile_bindings",
    "select tool_profile_entries", "select tool_profiles", "update chat_actions", "update heartbeat_runs"],
  settle: ["select chat_actions", "update chat_actions"],
  recovery: ["select heartbeat_run_events", "select heartbeat_runs", "update chat_actions"],
};
/**
 * Statements outside a ledger-tagged transaction that may carry the return's id. One: Paperclip's own
 * recovery (the fresh-continuation fallback, via openReviewReturnAttempt) reads the return row with
 * readReviewReturn and is left untagged, so that transaction's other statements stay its own. The shape
 * is named here; the case also requires readReviewReturn's exact statement (CLAIM_READ_SQL).
 */
const CLAIM_READS: string[] = ["select chat_actions"];
const CLAIM_READ_SQL = /^select [\s\S]* from "chat_actions" where \("chat_actions"\."id" = \$1 and "chat_actions"\."kind" = \$2\) limit \$3$/;
/**
 * The heartbeat's own run-execution writes of the run context (outside a transaction, e.g. execution_start)
 * may carry the return only as the context's reference, contextSnapshot.reviewReturn.returnId: the wake
 * context holds ids and digests only. Any other occurrence of the return's id in such a write fails.
 */
const RUN_CONTEXT_WRITE = "update heartbeat_runs";
/** The finding text is bound on no return-path statement: the seal keeps it in memory and stores digests only. */

type Statement = { connection: number; query: string; params: unknown[] };
const shape = (query: string) => {
  const q = query.trim().replace(/\s+/g, " ");
  const insert = /^insert into "?([a-z_]+)"?/i.exec(q);
  if (insert) return `insert ${insert[1]}`;
  const update = /^update "?([a-z_]+)"?/i.exec(q);
  if (update) return `update ${update[1]}`;
  const remove = /^delete from "?([a-z_]+)"?/i.exec(q);
  if (remove) return `delete ${remove[1]}`;
  if (/^(savepoint|release savepoint|rollback to savepoint)\b/i.test(q)) return q.split(" ")[0]!.toLowerCase();
  const from = /^(?:with [\s\S]*?\)\s*)?select\b[\s\S]*?\bfrom "?([a-z_]+)"?/i.exec(q);
  if (from) return `select ${from[1]}`;
  const fn = /^select ([a-z_]+)\(/i.exec(q);
  if (fn) return `select ${fn[1]}`;
  return q.slice(0, 60);
};
/** A statement as the failure messages show it: its shape and the start of its SQL. */
const show = (s: { query: string }) => `${shape(s.query)} :: ${s.query.trim().replace(/\s+/g, " ").slice(0, 220)}`;
const flat = (value: unknown): string => value === null || value === undefined ? ""
  : typeof value === "string" ? value : value instanceof Date ? value.toISOString() : JSON.stringify(value);

describeEmbeddedPostgres("chat channels: github review-return trace", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  it("tags every transaction that carries the return, keeps each phase to its shapes, and binds only the fixture's own ids",
    { timeout: 240_000 }, async () => {
      vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "review-return-trace-secret");
      vi.stubEnv("PAPERCLIP_INSTANCE_ID", "default");
      // A reviewer task on PR 418 with the default rating threshold, so a low score concludes "failure".
      const f = await rev.toolReplyFixture("github:paperclipai/paperclip:418");
      const head = "b".repeat(40);
      const companyId = f.companyId;
      const [resource] = await db.select().from(chatEndpointResources).where(and(
        eq(chatEndpointResources.endpointId, f.endpoint.id), eq(chatEndpointResources.type, "repository")));
      const repositoryId = String((resource!.metadata as { providerRepositoryId?: unknown }).providerRepositoryId);

      // The writer: a native agent, its task, and the PR registered through the
      // work-products route by the writer's own issue run (a signed registration).
      const [writer] = await db.insert(agents).values({ companyId, name: "Writer", role: "engineer", status: "active",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "openai/none" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
      const [tw] = await db.insert(issues).values({ companyId, title: "Writer task", status: "in_progress",
        assigneeAgentId: writer!.id }).returning();
      const [registeringRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: writer!.id, status: "running",
        scopeKind: "issue", issueId: tw!.id, contextSnapshot: { issueId: tw!.id } }).returning();
      const app = express();
      app.use(express.json());
      app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async () => null }));
      const { issueRoutes } = await import("../../routes/issues.js");
      app.use("/api", issueRoutes(db, {} as never));
      app.use(errorHandler);
      const jwt = createLocalAgentJwt(writer!.id, companyId, "paperclip_runner", registeringRun!.id, "owner-user")!;
      const prUrl = "https://github.com/paperclipai/paperclip/pull/418";
      const registered = await request(app).post(`/api/issues/${tw!.id}/work-products`).set("Authorization", `Bearer ${jwt}`)
        .send({ type: "pull_request", provider: "github", title: "Writer PR", url: prUrl, status: "active" });
      expect(registered.status, JSON.stringify(registered.body)).toBe(201);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, registeringRun!.id));

      // The repository opts in, through the product's configuration save.
      const management = githubChatManagementService(db, f.providerFetch);
      const current = await management.configuration(f.endpoint.id, "owner-user");
      await management.saveConfiguration(f.endpoint.id, { expectedRevision: current.revision, configuration: {
        ...current.configuration, repositories: { ...current.configuration.repositories,
          [repositoryId]: { ...(current.configuration.repositories?.[repositoryId] ?? {}), returnFailuresToRegisteredTask: true } } } },
      "owner-user");

      // GitHub: the read-only mint, the check run, and the pull as the return reads them.
      const readOnly = { metadata: "read", pull_requests: "read", checks: "read" };
      const tokens: string[] = [];
      const checks: Array<{ id: number; external_id: string; app: { id: number }; html_url: string }> = [];
      f.setSupplementalProviderFetch(async (input, init) => {
        const url = new URL(String(input));
        const method = init?.method ?? "GET";
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        if (method === "POST" && /\/access_tokens$/.test(url.pathname) && JSON.stringify(body?.permissions) === JSON.stringify(readOnly)) {
          const token = `ghs_trace_${randomUUID().replaceAll("-", "")}`;
          tokens.push(token);
          return Response.json({ token, permissions: readOnly, repository_selection: "selected",
            repositories: [{ id: Number(repositoryId), full_name: "paperclipai/paperclip" }] }, { status: 201 });
        }
        if (method === "GET" && /\/check-runs\/[0-9]+$/.test(url.pathname))
          return Response.json({ id: Number(url.pathname.split("/").at(-1)), head_sha: head, status: "completed", conclusion: "failure" });
        if (method === "GET" && url.pathname.endsWith("/pulls/418"))
          return Response.json({ number: 418, state: "open", merged: false, draft: false,
            head: { sha: head, repo: { full_name: "paperclipai/paperclip" } },
            base: { sha: "a".repeat(40), ref: "master", repo: { id: Number(repositoryId), full_name: "paperclipai/paperclip" } },
            user: { id: 42, login: "octocat", type: "User" }, labels: [] });
        if (url.pathname.endsWith("/pulls/418/files")) return Response.json(
          [{ filename: "src/math.ts", status: "modified", patch: "@@ -1 +1 @@\n-old\n+new" }]);
        if (url.pathname.endsWith("/pulls/418/comments") && method === "GET") return Response.json([]);
        if (url.pathname.endsWith("/pulls/418/comments") && method === "POST")
          return Response.json({ id: 420, body: body?.body, html_url: "https://github.com/paperclipai/paperclip/pull/418#discussion_r420",
            user: { login: f.endpoint.botUsername! } });
        if (method === "GET" && /\/commits\/[0-9a-f]{40}\/check-runs$/.test(url.pathname)) return Response.json({ check_runs: checks });
        if (/\/check-runs(\/[0-9]+)?$/.test(url.pathname) && method !== "GET") {
          const check = checks[0] ?? { id: 419, external_id: body?.external_id, app: { id: Number(f.endpoint.botExternalId) },
            html_url: "https://github.com/checks/419" };
          if (!checks.length) checks.push(check);
          return Response.json(check);
        }
        return undefined;
      });
      // Every request to api.github.com goes to the fake, including any made with the process's own fetch.
      const realFetch = globalThis.fetch;
      vi.stubGlobal("fetch", ((input: RequestInfo | URL, init?: RequestInit) =>
        String(input instanceof Request ? input.url : input).startsWith("https://api.github.com/")
          ? f.providerFetch(input as never, init) : realFetch(input, init)) as typeof fetch);
      const reviews = githubChatReviewService(db, f.providerFetch);
      await reviews.execute(f.session, "begin_review", { reviewedCommit: head });

      // The trace, at the driver. Time-passing writes below pause it.
      const client = (db as unknown as { $client: { options: { debug?: unknown } } }).$client;
      const statements: Statement[] = [];
      const capture = (on: boolean) => {
        client.options.debug = on ? (connection: number, query: string, params: unknown[]) =>
          statements.push({ connection, query, params: [...(params ?? [])] }) : undefined;
      };
      /** The test's own reads of the ledger, made with the capture paused: they are not the product's statements. */
      const readReturn = async (id: string) => {
        capture(false);
        try { return (await db.select().from(chatActions).where(eq(chatActions.id, id)))[0]!; } finally { capture(true); }
      };
      const findingBody = `TRACE-FINDING-${randomUUID()}: divide by zero on the changed line`;
      capture(true);
      let returnId = "";
      let runId: string | null = null;
      let attempt = 1;
      // The real queue admits and claims the run; its execution waits at the native-runtime seam while the claim
      // and seal gates run, then fails at the provider boundary (no provider exists in this test).
      let release!: () => void;
      const held = new Promise<void>((resolve) => { release = resolve; });
      let reachedSelection!: () => void;
      const atSelection = new Promise<void>((resolve) => { reachedSelection = resolve; });
      await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
      const heartbeat = heartbeatService(db, { runtimeEnv: { PAPERCLIP_INSTANCE_ID: "default" },
        beforeNativeRuntimeSelection: async () => { reachedSelection(); await held; },
        nativeSessionBackendFactory: () => { throw new Error("No provider in this test"); } });
      try {
        // enqueue: a real failing submission, processed and published.
        const submitted = await reviews.execute(f.session, "submit_review", { reviewedCommit: head, score: 2, complete: true,
          summary: "Failing review", rationale: "One error on the changed line.",
          coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [] },
          findings: [{ key: "trace-1", path: "src/math.ts", line: 1, side: "RIGHT", severity: "error", category: "correctness",
            body: findingBody }] }, "submit-trace");
        expect(submitted).toMatchObject({ status: "processed" });
        capture(false);
        const [review] = await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.runId, f.session.runId));
        const [row] = await db.select().from(chatActions).where(and(eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND),
          sql`${chatActions.payload}->>'reviewId' = ${review!.id}`));
        capture(true);
        expect(row?.payload).toMatchObject({ disposition: "deliver" });
        returnId = row!.id;

        // The worker's pass: lease, preflight, readiness, the read, admission.
        const worker = reviewWriterReturnService(db, { heartbeat, fetchImpl: f.providerFetch });
        await worker.sweepPending();
        const admitted = await readReturn(returnId);
        expect(admitted!.result, JSON.stringify(admitted!.result)).toMatchObject({ state: "admitted" });
        runId = (admitted!.result as { runId: string }).runId;
        // The queue claimed the run (its own claim gate ran) and holds it at the seam.
        // Bounded by the test's own timeout.
        await atSelection;
        attempt = Number((admitted!.result as { attempt?: number }).attempt ?? 1);

        // Claim and seal: the gate calls, inside a transaction that locks the task and the run.
        const gated = <T>(fn: (tx: TestDb, run: typeof heartbeatRuns.$inferSelect) => Promise<T>) => db.transaction(async (tx) => {
          await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, tw!.id)).for("update");
          const [run] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId!)).for("update");
          return fn(tx as unknown as TestDb, run!);
        });
        expect(await gated((tx) => revalidateReturn(tx, { companyId, returnId, gate: "claim", attempt })))
          .toMatchObject({ kind: "ok" });
        expect(await gated((tx, run) => sealFirstTurnReviewReturn(tx, { run, ref: { returnId, attempt } })))
          .toMatchObject({ kind: "sealed" });

        // The run ends before an accepted turn: the provider boundary fails.
        release();
        await heartbeat.drainActiveRunExecutions();
        capture(false);
        const [ended] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId!));
        capture(true);
        if (!["failed", "cancelled", "timed_out"].includes(ended!.status)) await heartbeat.cancelRun(runId!);
        capture(false);
        await db.update(chatActions).set({ result: sql`${chatActions.result} || ${JSON.stringify({ nextAttemptAt: new Date(0).toISOString() })}::jsonb` })
          .where(eq(chatActions.id, returnId));
        capture(true);
        // recovery: the worker reconciles the ended run and re-admits.
        await worker.sweepPending();
        const recovered = await readReturn(returnId);
        expect(recovered!.result).toMatchObject({ failedRuns: 1 });
      } finally {
        capture(false);
        release?.();
        await heartbeat.drainActiveRunExecutions().catch(() => undefined);
        vi.unstubAllGlobals();
      }

      // ---- The trace.
      type Attributed = Statement & { phase: Phase | null; inTransaction: boolean };
      const attributed: Attributed[] = [];
      const open = new Map<number, { phase: Phase | null; statements: Attributed[] }>();
      const badTags: string[] = [];
      for (const statement of statements) {
        const verb = statement.query.trim().toLowerCase();
        if (verb === "begin") { open.set(statement.connection, { phase: null, statements: [] }); continue; }
        const transaction = open.get(statement.connection);
        if (verb === "commit" || verb === "rollback") { open.delete(statement.connection); continue; }
        if (transaction && /set_config/i.test(statement.query) && statement.params[0] === SETTING) {
          const value = String(statement.params[1] ?? "");
          const [id, phase] = value.split("/");
          if (id === returnId && (PHASES as readonly string[]).includes(phase ?? "")) transaction.phase = phase as Phase;
          else badTags.push(value);
          continue;
        }
        attributed.push({ ...statement, phase: transaction?.phase ?? null, inTransaction: !!transaction });
      }
      expect.soft(badTags, "tags naming another return or an unknown phase").toEqual([]);

      const carries = (s: Statement, needle: string) => s.query.includes(needle) || s.params.some((p) => flat(p).includes(needle));
      const namedRead = (s: Statement) => CLAIM_READS.includes(shape(s.query)) && CLAIM_READ_SQL.test(s.query.trim());
      const untagged = attributed.filter((s) => s.inTransaction && s.phase === null && carries(s, returnId) && !namedRead(s))
        .map(show);
      expect.soft(untagged, "statements carrying the return before any tag in their transaction").toEqual([]);
      const referenceOnly = (s: Statement) => shape(s.query) === RUN_CONTEXT_WRITE && /"context_snapshot" = \$/.test(s.query)
        && s.params.every((p) => {
          if (!flat(p).includes(returnId)) return true;
          let value: unknown = p;
          if (typeof p === "string") { try { value = JSON.parse(p); } catch { return false; } }
          const context = value as { reviewReturn?: { returnId?: unknown } } | null;
          if (!context || typeof context !== "object" || context.reviewReturn?.returnId !== returnId) return false;
          const { reviewReturn, ...rest } = context as Record<string, unknown>;
          const { returnId: _ref, ...reference } = reviewReturn as Record<string, unknown>;
          return !JSON.stringify(rest).includes(returnId) && !JSON.stringify(reference).includes(returnId);
        });
      const loose = attributed.filter((s) => !s.inTransaction && carries(s, returnId) && !namedRead(s) && !referenceOnly(s)).map(show);
      expect.soft(loose, "statements outside a transaction carrying the return").toEqual([]);

      const offShape = attributed.filter((s) => s.phase && !SHAPES[s.phase].includes(shape(s.query)))
        .map((s) => `${s.phase}: ${show(s)}`);
      expect.soft([...new Set(offShape)], "statements outside their phase's shapes").toEqual([]);
      const seen = new Set(attributed.map((s) => s.phase).filter(Boolean));
      expect.soft(PHASES.filter((phase) => !seen.has(phase)), "phases the drive did not reach").toEqual([]);

      // Bound values. The fixture's own ids are every id in a row of this company (any table with company_id),
      // plus the all-zero sentinel. No other id may be bound on the return path.
      capture(false);
      const scoped = await db.execute(sql`select table_name from information_schema.columns
        where table_schema = 'public' and column_name = 'company_id'`) as unknown as Array<{ table_name: string }>;
      const own = new Set<string>([companyId, "00000000-0000-0000-0000-000000000000"]);
      for (const { table_name } of scoped) {
        const rows = await db.execute(sql`select row_to_json(t)::text as j from ${sql.identifier(table_name)} t
          where company_id = ${companyId}`) as unknown as Array<{ j: string }>;
        for (const { j } of rows) for (const id of j.match(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi) ?? [])
          own.add(id.toLowerCase());
      }
      const uuid = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi;
      const foreign = attributed.filter((s) => s.phase).flatMap((s) => s.params.flatMap((p) => flat(p).match(uuid) ?? [])
        .filter((id) => !own.has(id.toLowerCase())).map((id) => `${s.phase}: ${shape(s.query)}: ${id}`));
      expect.soft([...new Set(foreign)], "bound ids that are not this fixture's own").toEqual([]);
      const secrets = [...tokens, f.privateKey.split("\n").filter((line) => line && !line.startsWith("-----"))[1]!];
      expect.soft(statements.filter((s) => secrets.some((secret) => carries(s, secret))).map((s) => shape(s.query)),
        "statements carrying a token or the App key").toEqual([]);
      expect.soft(attributed.filter((s) => s.phase && carries(s, findingBody)).map((s) => `${s.phase}: ${show(s)}`),
        "return-path statements carrying the finding text").toEqual([]);
    });
});
