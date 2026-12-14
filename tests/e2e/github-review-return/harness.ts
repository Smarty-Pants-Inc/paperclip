// Playwright wrapper over the shared review-return stack (fixtures/harness.mjs) and the shared
// GitHub fixture (fixtures/github-fixture.mjs).
//
// One in-process Paperclip stack per Playwright worker: real server, embedded Postgres, webhook
// ingress, heartbeat queue, tool gateway, publication worker, the return ledger and its gates.
// Simulated: only api.github.com (the fixture), and the writer's registered PR and busy run,
// which the shared harness seeds by SQL. The config preloads the fixture into the worker
// (NODE_OPTIONS) before the server is imported.
//
// Names: ledger kind `github_review_writer_return`, one row per processed assessment,
// `payload.disposition` deliver|retire, mutable state in `result.state`, a final end state with
// `result.final = true`.
import { createHash, generateKeyPairSync } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { test as base, expect } from "@playwright/test";
import { assertNoExternalDatabaseConfig, assertRunnerStateInsideHome, disposablePort, pinDisposableEnvironment } from "./disposable-env";

export { expect };

const REPO_ROOT = path.resolve(import.meta.dirname, "../../..");
const FIXTURES = path.join(import.meta.dirname, "fixtures");
const CONTROL = `http://127.0.0.1:${process.env.GH_FIXTURE_CONTROL_PORT ?? 3499}/__fixture`;

export const RETURN_KIND = "github_review_writer_return";
export const OPEN_STATES = ["received", "parked", "admitted", "sealed"];

// ---------------------------------------------------------------- the shared stack (one per worker)
// The shared modules are plain ESM without types; this is the slice used here.
type Sql = ((strings: TemplateStringsArray, ...values: unknown[]) => Promise<any[]>) & { json(value: unknown): unknown };
type Shared = {
  sql: Sql; home: string; origin: string; instance: { databaseUrl: string }; stop(): Promise<void>;
  api(route: string, body?: unknown, method?: string, headers?: Record<string, string>): Promise<any>;
  until<T>(label: string, read: () => Promise<T>, ms?: number, every?: number): Promise<NonNullable<T>>;
};
type Lib = {
  fx: {
    APP_ID: number; INSTALL: number; SLUG: string; REPO: { id: number; full_name: string };
    checks: Map<number, any>; comments: Map<number, any>;
    setPull(o: { number?: number; headSha?: string; state?: string; title?: string }): unknown;
    head(n: number): string | undefined; prUrl(n: number): string; requestLog(): any[];
  };
  startStack(o: { home: string; serverDir: string }): Promise<Shared>;
  writeReviewPlan(planDir: string, o: { byPr?: Record<string, unknown>; default?: unknown }): void;
  seedCompanyAndAgents(s: Shared, o: Record<string, unknown>): Promise<{ companyId: string; reviewer: string; writer: string; planDir: string }>;
  configureGitHubEndpoint(s: Shared, o: Record<string, unknown>): Promise<{ endpointId: string; publicId: string; webhookSecret: string }>;
  seedWriterTask(s: Shared, o: Record<string, unknown>): Promise<{ tw: string; registeringRun: string; workProductId: string; prUrl: string; pr: number; registration: string }>;
  seedGitRepo(s: Shared, o: { pr: number; dir?: string }): Promise<{ dir: string; baseSha: string; headSha: string; branch: string }>;
  seedProject(s: Shared, o: { companyId: string; cwd: string; name?: string }): Promise<{ projectId: string; workspaceId: string }>;
  holdWriterRun(s: Shared, o: Record<string, unknown>): Promise<{ runId: string; release(): Promise<void> }>;
  submitFailingReview(s: Shared, o: Record<string, unknown>): Promise<{
    assessmentActionId: string; reviewId: string; tr: string; headSha: string; conclusion: string }>;
};
let lib: Lib | undefined;
let shared: Promise<Shared> | undefined;
export async function ensureShared(): Promise<Shared> {
  shared ??= (async () => {
    lib = (await import(pathToFileURL(path.join(FIXTURES, "harness.mjs")).href)) as Lib;
    // A disposable instance, never the checkout's own (see disposable-env.ts): applied here again, with the instance's home,
    // before the server is imported, and checked before it starts. The post-start checks are a second line.
    const home = realpathSync(mkdtempSync(path.join(tmpdir(), "grr-home-")));
    const port = disposablePort();
    if (!Number.isInteger(port) || port <= 0) throw new Error("GRR_PORT is not set: run through the review-return Playwright config");
    pinDisposableEnvironment({ port, home });
    assertNoExternalDatabaseConfig(home);
    const stack = await lib.startStack({ home, serverDir: path.join(REPO_ROOT, "server") });
    await assertDisposableInstance(stack, home, port);
    return stack;
  })();
  return shared;
}
const fx = () => lib!.fx;

/**
 * After start: the server listens on this run's own loopback port (its agents are given that address), and its database is
 * the instance's own embedded one: on loopback, with its data directory inside the instance home.
 */
async function assertDisposableInstance(stack: Shared, home: string, port: number) {
  if (stack.origin !== `http://127.0.0.1:${port}` || process.env.PAPERCLIP_API_URL !== stack.origin) {
    await stack.stop();
    throw new Error(`the server listens at ${stack.origin}, not on this run's own loopback port ${port}; refusing to run`);
  }
  const url = new URL(stack.instance.databaseUrl);
  if (!["127.0.0.1", "localhost", "::1", "[::1]"].includes(url.hostname)) {
    await stack.stop();
    throw new Error(`the stack's database is not on loopback (${url.hostname}); refusing to run`);
  }
  const [row] = await stack.sql`select current_setting('data_directory') as dir`;
  if (!realpathSync(String(row.dir)).startsWith(home + path.sep)) {
    await stack.stop();
    throw new Error("the stack's database is not inside the disposable home; refusing to run");
  }
}

/**
 * Stops the worker's stack when the worker ends. First it keeps the fixture's GitHub request log, which otherwise
 * lives only in this worker's memory, as `github-requests-<project>.jsonl` in the project's output directory, so a
 * posted run carries every request the stack made to the GitHub family (blocked ones included).
 */
export const test = base.extend<object, { stackLifecycle: void }>({
  stackLifecycle: [async ({}, use, workerInfo) => {
    await use();
    if (!shared) return;
    const stack = await shared;
    try {
      mkdirSync(workerInfo.project.outputDir, { recursive: true });
      writeFileSync(path.join(workerInfo.project.outputDir, `github-requests-${workerInfo.project.name}.jsonl`),
        fx().requestLog().map((entry) => JSON.stringify(entry)).join("\n") + "\n");
    } finally {
      await stack.stop();
    }
  }, { scope: "worker", auto: true }],
});

export async function api<T = any>(route: string, body?: unknown, method?: string, headers?: Record<string, string>): Promise<T> {
  return (await ensureShared()).api(route, body, method, headers);
}
export async function until<T>(label: string, read: () => Promise<T | null | undefined | false>, ms = 120_000, every = 400): Promise<T> {
  const end = Date.now() + ms;
  do {
    const value = await read();
    if (value) return value;
    await delay(every);
  } while (Date.now() < end);
  throw new Error(`Timed out: ${label}`);
}

/** Kept for specs that close their database handle; the worker's shared stack closes it when the worker ends. */
export async function closeSql(): Promise<void> {}

// ---------------------------------------------------------------- GitHub fixture
/** The fixture's control endpoint (rules and holds; everything else is read in-process). */
export async function fixture<T = any>(route: string, body?: unknown): Promise<T> {
  const response = await fetch(CONTROL + route, {
    method: body === undefined ? "GET" : "POST",
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`fixture ${route} -> ${response.status}`);
  return (await response.json()) as T;
}
/** Hold GETs made with a read-only token (the return's own reads) until released. */
export async function holdReadOnlyReads(match = "/pulls/[0-9]+$"): Promise<string> {
  const { ids } = await fixture<{ ids: string[] }>("/script", { rules: [{ method: "GET", pathRegex: match, times: 1000, hold: true, tokenReadOnly: true }] });
  return ids[0];
}
export async function heldReads(ruleId: string): Promise<number> { return (await fixture<any>("/state")).heldWaiting?.[ruleId] ?? 0; }
export async function releaseReads(ruleId: string) { await fixture("/release", { id: ruleId }); }
export async function githubLog(since = 0): Promise<any[]> { await ensureShared(); return fx().requestLog().filter((e) => e.seq > since); }
export async function githubLogMark(): Promise<number> { await ensureShared(); return fx().requestLog().at(-1)?.seq ?? 0; }
/** A request made with a token the fixture minted with no write or admin permission: the return's own reads. */
export const isReadOnlyRequest = (entry: { readOnly?: boolean }) => entry.readOnly === true;
/** The mint of the return's read-only token: the App's own request, asking for exactly the read permissions. */
export const isReturnMint = (entry: { method?: string; path?: string; requestBody?: { permissions?: Record<string, string> } }) =>
  entry.method === "POST" && /\/app\/installations\/\d+\/access_tokens$/.test(entry.path ?? "")
  && JSON.stringify(Object.entries(entry.requestBody?.permissions ?? {}).sort())
    === JSON.stringify(Object.entries({ metadata: "read", pull_requests: "read", checks: "read" }).sort());

// ---------------------------------------------------------------- assessments
export type Finding = { key: string; path: string; line: number; side: "LEFT" | "RIGHT"; severity: "info" | "warning" | "error"; category: string; body: string };
export type Assessment = ReturnType<typeof assessment>;
export function assessment(head: string, o: { score?: 0 | 1 | 2 | 3 | 4 | 5; complete?: boolean; findings?: Finding[] } = {}) {
  return {
    reviewedCommit: head,
    score: o.score ?? 2,
    complete: o.complete ?? true,
    summary: "Fixture review of the added line.",
    rationale: "Fixture rationale held constant so public bytes can be compared.",
    coverage: { reviewedPaths: ["src/app.js"], omittedPaths: [], limitations: [] },
    findings: o.findings ?? [],
  };
}
export const finding = (key: string, o: Partial<Finding> = {}): Finding => ({
  key, path: "src/app.js", line: 2, side: "RIGHT", severity: "error", category: "correctness",
  body: `GRR-FINDING-${key}: \`a / 0\` always yields Infinity; guard the divisor.`, ...o,
});

// ---------------------------------------------------------------- one company, endpoint, reviewer and writer
export type Stack = Awaited<ReturnType<typeof bootStack>>;
export async function bootStack(label: string) {
  const s = await ensureShared();
  const seeded = await lib!.seedCompanyAndAgents(s, { reviewerMode: "scripted", name: `GRR ${label}`, planDir: `${s.home}/plans-${label}` });
  const gh = await lib!.configureGitHubEndpoint(s, { companyId: seeded.companyId, reviewer: seeded.reviewer });
  const [link] = await s.sql`select principal_id, paperclip_user_id from chat_identity_links where endpoint_id=${gh.endpointId} limit 1`;
  const stack = { shared: s, db: s.sql, k: { APP_ID: fx().APP_ID }, ...seeded, ...gh, principalId: link.principal_id as string,
    /** The Paperclip user the seeded GitHub person is linked to; a revoked link is restored to it. */
    linkedUserId: link.paperclip_user_id as string, heldRuns: new Set<string>() };
  await saveConfiguration(stack, { toolsEnabled: true });
  return stack;
}

/** The bot's saved configuration, through the product's own route. `policy` patches `defaults`. */
export async function saveConfiguration(stack: Pick<Stack, "endpointId">, o: { toolsEnabled?: boolean; policy?: Record<string, unknown> } = {}) {
  const current = await api(`/chat-endpoints/${stack.endpointId}/github/configuration`);
  return api(`/chat-endpoints/${stack.endpointId}/github/configuration`, {
    expectedRevision: current.revision,
    configuration: {
      ...current.configuration,
      ...(o.toolsEnabled === undefined ? {} : { toolsEnabled: o.toolsEnabled }),
      defaults: { ...current.configuration.defaults, ...(o.policy ?? {}) },
    },
  }, "PUT");
}

/** The one opt-in: the repository policy `returnFailuresToRegisteredTask` (absent means off). There is no instance switch. */
export async function setReturn(stack: Pick<Stack, "endpointId">, on: boolean, extraPolicy: Record<string, unknown> = {}) {
  await saveConfiguration(stack, { policy: { returnFailuresToRegisteredTask: on, ...extraPolicy } });
}

// ---------------------------------------------------------------- one reviewed pull request
export type Case = Awaited<ReturnType<typeof reviewCase>>;
let nextPr = 100;
/**
 * A fresh PR with its writer task and registered pull request, then a reviewer run that submits
 * `assess(head)` on the real tool gateway. Returns once the assessment's publication has processed
 * and the settle fence holds.
 */
export async function reviewCase(stack: Stack, o: {
  label: string;
  assess: (head: string) => Assessment;
  register?: boolean;
  settle?: boolean;
  /** Keep the writer mid-run (a running run on T_w) before the reviewer submits. */
  busyWriter?: boolean;
  /** Make the writer a native agent with a real model (needs HARNESS_GATEWAY_*). */
  runnerWriter?: boolean;
  /**
   * Make the writer a native agent without a model. The ledger ends a return for a writer that is not native
   * (`runtime_unsupported`) at once, so every case that must see an open row and end it before any turn uses this.
   */
  nativeWriter?: boolean;
  /** Give the writer task the maintained review path a writer awaiting re-review holds (see `holdReviewPath`). */
  reviewMonitor?: boolean;
  /** A real git repository for the PR, and the writer task in a project whose primary workspace is it (see `seedWriterRepo`). */
  writerRepo?: boolean;
  /** Grant the writer the company's GitHub tool connection (see `seedWriterGitHub`). */
  writerGitHub?: boolean;
}) {
  const { db, companyId } = stack;
  const pr = nextPr++;
  // With a repository, its real head and base are the PR's (seedGitRepo sets them on the fixture); never overwrite them.
  const repo = o.writerRepo ? await seedWriterRepo(stack, pr) : null;
  const head = repo?.headSha ?? createHash("sha1").update(`grr-head-${pr}`).digest("hex");
  if (!repo) fx().setPull({ number: pr, headSha: head, state: "open", title: `Fixture change ${pr}` });
  const url = fx().prUrl(pr);
  let tw: string | null = null;
  let busy: { runId: string; release(): Promise<void> } | null = null;
  if (o.register !== false) {
    const w = await lib!.seedWriterTask(stack.shared, { companyId, writer: stack.writer, pr, identifier: `GRR-${pr}`,
      ...(repo ? { projectId: repo.projectId } : {}) });
    tw = w.tw;
    // The shared seed registers the PR through the real create route as the writer's own signed run.
    // A native writer is set only after that run has settled, as the delivery spec does, so no recovery of the
    // seeded run starts on a host without a working Runner.
    if (o.nativeWriter) await until("registration settled", async () => (await db`select id from heartbeat_runs
      where company_id=${companyId} and status in ('queued','running')`).filter((r) => !stack.heldRuns.has(r.id)).length === 0);
    if (o.busyWriter) { busy = await lib!.holdWriterRun(stack.shared, { companyId, writer: stack.writer, tw }); stack.heldRuns.add(busy.runId); }
    if (o.reviewMonitor) await holdReviewPath(tw, url);
  }
  if (o.writerGitHub) await seedWriterGitHub(stack);
  if (o.nativeWriter) await nativeWriterWithoutModel(stack);
  if (o.runnerWriter) await useRunnerWriter(stack);
  const baseline = new Date();
  const requestMark = await githubLogMark();
  const assessmentToSubmit = o.assess(head);
  // The scripted reviewer reads its PR head from read_pull_request and falls back to the plan's own head. Cases run
  // one at a time, so the default plan carries this case's head: the fallback then works on any round of the shared harness.
  lib!.writeReviewPlan(stack.planDir, { byPr: {}, default: { ...assessmentToSubmit, headSha: head } });
  const published = await lib!.submitFailingReview(stack.shared, {
    companyId, endpointId: stack.endpointId, publicId: stack.publicId, webhookSecret: stack.webhookSecret, planDir: stack.planDir, pr,
    plan: assessmentToSubmit, timeoutMs: 240_000,
  });
  const c = { pr, url, head, repo, tw, busy, tr: published.tr, reviewId: published.reviewId, assessmentActionId: published.assessmentActionId,
    conclusion: published.conclusion, baseline, requestMark, assessment: assessmentToSubmit };
  if (o.settle !== false) await settle(stack);
  return c;
}

/** No run live except a seeded busy one, and no open action except return rows (those are what the specs read). */
export async function settle(stack: Stack, ms = 120_000) {
  const { db, companyId, endpointId } = stack;
  await until("settled", async () => {
    const live = (await db`select id from heartbeat_runs where company_id=${companyId} and status in ('queued','running')`)
      .filter((r) => !stack.heldRuns.has(r.id));
    const open = await db`select id from chat_actions where endpoint_id=${endpointId} and kind <> ${RETURN_KIND}
      and (status in ('received','processing') or (status='failed' and result->>'retryable'='true'))`;
    return live.length === 0 && open.length === 0;
  }, ms, 500);
}

/**
 * A real git repository for PR `pr` and a project whose primary workspace is a local path to it. The repository has
 * `main` (the base) and `fix-<pr>` (one commit adding the seeded line), checked out; the fixture PR's head and base are
 * its real shas. With no execution-workspace policy the writer's run executes in that working tree, so the writer can
 * verify the head locally and commit its correction there. Pass `projectId` to the writer task's seed.
 */
export async function seedWriterRepo(stack: Pick<Stack, "shared" | "companyId">, pr: number) {
  await ensureShared();
  const repo = await lib!.seedGitRepo(stack.shared, { pr });
  const project = await lib!.seedProject(stack.shared, { companyId: stack.companyId, cwd: repo.dir, name: `Fixture project ${pr}` });
  return { ...repo, ...project };
}

/** A writer task on a fresh PR with a real repository (seedWriterRepo) and a running writer run on it, with no review. */
let nextWorkPr = 800;
export async function seedWriterAtWork(stack: Stack) {
  await ensureShared();
  const pr = nextWorkPr++;
  const repo = await seedWriterRepo(stack, pr);
  const { tw } = await lib!.seedWriterTask(stack.shared, { companyId: stack.companyId, writer: stack.writer, pr, identifier: `GRW-${pr}`,
    projectId: repo.projectId });
  const run = await lib!.holdWriterRun(stack.shared, { companyId: stack.companyId, writer: stack.writer, tw });
  stack.heldRuns.add(run.runId);
  return { pr, repo, tw, run };
}

/**
 * The company's GitHub tool connection, granted to the writer the way a company grants an agent its GitHub access:
 * the GitHub app's "Custom GitHub App" method (the fixture App and installation, the fixture repository), connected
 * through the product's connect route as an organization connection, its read-only GitHub tools enabled for the
 * writer, and installed on the writer. The tools are GitHub's hosted MCP server, called by the tool gateway; the
 * fixture answers that endpoint in-process. Once per company; `o.pr` is accepted for callers that pass the case's PR.
 * Returns ids only, never the credential.
 */
const writerGitHubConnections = new Map<string, Promise<{ connectionId: string; grantId: string }>>();
export function seedWriterGitHub(stack: Pick<Stack, "companyId" | "writer" | "db">, _o: { pr?: number } = {}) {
  let seeded = writerGitHubConnections.get(stack.companyId);
  if (!seeded) {
    seeded = (async () => {
      await ensureShared();
      const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
      const connected = await api<{ connectionId: string; actions: { readOnly: { catalogEntryId: string }[]; canMakeChanges: { catalogEntryId: string }[] } }>(
        `/companies/${stack.companyId}/tools/apps/connect`, {
          galleryKey: "github", connectionMethodKey: "app-installation", name: "GitHub",
          configValues: { version: "1", appId: String(fx().APP_ID), installationId: String(fx().INSTALL),
            repositories: fx().REPO.full_name, permissionProfile: "author" },
          credentialValues: { "credentials.privateKey": privateKey }, grantKind: "organization",
        });
      const readOnly = connected.actions.readOnly.map((row) => row.catalogEntryId);
      await api(`/companies/${stack.companyId}/tools/apps/${connected.connectionId}/finish`, {
        enabledCatalogEntryIds: readOnly, askFirstCatalogEntryIds: [], access: { agentIds: [stack.writer] } });
      await api(`/tool-connections/${connected.connectionId}/installs`, { installs: [{ targetType: "agent", targetId: stack.writer }] }, "PUT");
      const [grant] = await stack.db`select id from connection_grants where connection_id=${connected.connectionId}
        and company_id=${stack.companyId} and status='active' order by created_at limit 1`;
      if (!grant) throw new Error("seedWriterGitHub: the GitHub connection has no active grant");
      return { connectionId: connected.connectionId, grantId: grant.id as string };
    })();
    writerGitHubConnections.set(stack.companyId, seeded);
  }
  return seeded;
}

/**
 * An in-review writer task with no maintained path (no reviewer, participant, monitor, run, wake, interaction or
 * approval) gets one `issue_review_path_lost` recovery wake after its run ends. A writer that opened a pull request
 * and awaits its re-review holds a one-shot issue monitor for that pending check, which is what the product's own
 * recovery instruction asks for. This sets one through the issue route, due after any case's window.
 */
export async function holdReviewPath(issueId: string, prUrl: string, dueInMs = 6 * 60 * 60_000) {
  await api(`/issues/${issueId}`, { executionPolicy: { monitor: {
    nextCheckAt: new Date(Date.now() + dueInMs).toISOString(), scheduledBy: "board",
    notes: `Awaiting re-review of ${prUrl}.`,
  } } }, "PATCH");
}

// ---------------------------------------------------------------- observations
export async function returnRows(stack: Stack, reviewId: string) {
  return stack.db`select id, status, provider_action_id, payload, result, created_at, updated_at from chat_actions
    where endpoint_id=${stack.endpointId} and kind=${RETURN_KIND} and payload->>'reviewId'=${reviewId} order by created_at`;
}
export async function allReturnRows(stack: Stack) {
  return stack.db`select id, status, payload, result from chat_actions where endpoint_id=${stack.endpointId} and kind=${RETURN_KIND}`;
}
/**
 * Wakes and runs the writer task received since the case's baseline (the RED reading: a registered writer receives nothing).
 * Paperclip's own recovery wakes and runs (disposition repair, watchdogs) are returned apart in `independent`:
 * they are not a return, and they are reported, not hidden.
 */
export async function writerActivity(stack: Stack, c: { tw: string | null; baseline: Date }) {
  const { db, companyId } = stack;
  const all = await db`select id, reason, source, status from agent_wakeup_requests where company_id=${companyId}
    and payload->>'issueId'=${c.tw} and created_at >= ${c.baseline}`;
  const allRuns = await db`select r.id, r.status, r.context_snapshot->>'wakeReason' as reason, r.context_snapshot->>'source' as source
    from heartbeat_runs r where r.company_id=${companyId} and r.created_at >= ${c.baseline}
    and coalesce(r.issue_id, r.native_issue_id, case when r.context_snapshot->>'issueId' ~ '^[0-9a-fA-F-]{36}$' then (r.context_snapshot->>'issueId')::uuid end) = ${c.tw}`;
  const recovery = (x: { reason?: string | null; source?: string | null }) => /disposition_repair|recovery|watchdog|stranded/i.test(`${x.reason ?? ""} ${x.source ?? ""}`);
  return {
    wakes: all.filter((x) => !recovery(x)), runs: allRuns.filter((x) => !recovery(x)),
    independent: { wakes: all.filter(recovery), runs: allRuns.filter(recovery) },
  };
}
/** The Paperclip Review check as GitHub holds it for this head, and the bot's comments on this PR (the public bytes). */
export async function publicBytes(c: { head: string; pr: number }) {
  await ensureShared();
  return {
    checks: [...fx().checks.values()].filter((x) => x.head_sha === c.head).map(({ id, html_url, ...rest }) => rest),
    comments: [...fx().comments.values()].filter((x) => x.pr === c.pr && x.user?.login?.endsWith("[bot]"))
      .map(({ id, html_url, created_at, updated_at, issue_url, pull_request_url, node_id, ...rest }) => rest),
  };
}
/**
 * Public bytes with this case's ids replaced, so two runs of one assessment on two pull requests compare equal.
 * Only per-case values are replaced: the PR number, the head, ids, the id-keyed marker hashes (each marker keeps
 * its kind) and the response-version timestamp. Everything else, text, conclusion, title, markers' kinds and
 * order, must be byte-for-byte equal. Object keys are compared in sorted order.
 */
export async function publicFingerprint(c: { head: string; pr: number; tr: string; tw: string | null; reviewId: string }) {
  // Canonical JSON: object keys sorted, arrays in their order. The fixture builds a stored check by merging the
  // create and update request bodies, so its key order follows the call order, which is not public text.
  const text = JSON.stringify(await publicBytes(c), (_key, value) =>
    value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map((key) => [key, value[key]]))
      : value);
  return text
    .replaceAll(c.head, "<HEAD>")
    // Before the generic SHA rule: a marker hash is longer than 40 hex digits and would be cut, not replaced.
    .replace(/(<!-- paperclip-[a-z]+(?:-[a-z]+)*:)[0-9a-f]{16,}( -->)/g, "$1<HASH>$2")
    .replace(/(<!-- paperclip-response-version:)\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z( -->)/g, "$1<VERSION>$2")
    .replace(/"pr":\d+/g, '"pr":"<N>"')
    .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g, "<UUID>")
    .replace(/[0-9a-f]{40}/g, "<SHA>")
    .replace(/\b[A-Z][A-Z0-9]*-\d+\b/g, "<IDENT>")
    .replace(/pull\/\d+/g, "pull/<N>")
    .replace(/(issues|pulls)\/\d+/g, "$1/<N>")
    .replace(/(runs|issuecomment-|discussion_r)\d+/g, "$1<ID>")
    .replace(/"(external_id|details_url)":"[^"]*"/g, '"$1":"<ID>"');
}
/**
 * The instance's own idle report, read through its route. `chatActions` is the state of the check that
 * covers every chat_actions row (return rows included): `none` means no row holds the instance awake,
 * `present` means one does.
 *
 * The product inventories persisted work only for the caller that owns a quiet idle hold: without one the
 * diagnostics stop at `inspection.hold: unknown` and carry no `chat_actions` check. So each read takes an
 * idle hold through the product's route, reads the report as its owner, and releases the hold. A hold
 * that is not quiet (an active run or a pending wake) yields no `chat_actions` check; callers poll.
 */
export async function idleReport(): Promise<{ chatActions: string | undefined; backgroundWork: string; checks: { reason: string; state: string }[] }> {
  const hold = await api<{ ownerId: string }>("/instance/task-drain", { purpose: "idle", ttlMs: 30_000 }, "POST");
  const owner = encodeURIComponent(hold.ownerId);
  try {
    const report = await api(`/instance/task-drain?idleSleepSafety=1&idleSleepDiagnostics=1&ownerId=${owner}`);
    const checks: { reason: string; state: string }[] = report.idleSleepSafety?.diagnostics?.checks ?? [];
    return { chatActions: checks.find((x) => x.reason === "chat_actions")?.state, backgroundWork: report.idleSleepSafety?.backgroundWork, checks };
  } finally {
    await api(`/instance/task-drain?ownerId=${owner}`, undefined, "DELETE").catch(async (error) => {
      // A hold that already expired has no owner left to release; anything else is a real failure.
      if ((await api("/instance/task-drain")).ownerId) throw error;
    });
  }
}

// ---------------------------------------------------------------- a native writer without a model
/** A native writer without a model: enough for every case that must end before any turn. */
export async function nativeWriterWithoutModel(stack: Pick<Stack, "db" | "writer">) {
  await stack.db`update agents set adapter_type='paperclip_runner',
    adapter_config=${stack.db.json({ provider: "pi_rpc", model: "openai/none" })},
    runtime_config=${stack.db.json({ heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } })}
    where id=${stack.writer}`;
}

// ---------------------------------------------------------------- a native writer with a real model
/** Needs a host where the native Runner already works, and an OpenAI-compatible gateway (the shared harness's runner env). */
export const runnerWriterEnv = ["HARNESS_GATEWAY_BASE_URL", "HARNESS_GATEWAY_KEY_FILE", "HARNESS_MODEL_ID"] as const;
export const runnerWriterConfigured = () => runnerWriterEnv.every((name) => Boolean(process.env[name]));
// As the shared harness: protocol messages -> provider anthropic; responses | chat -> provider openai.
const gatewayProtocol = () => {
  const protocol = process.env.HARNESS_GATEWAY_PROTOCOL ?? "chat";
  if (!["messages", "responses", "chat"].includes(protocol)) throw new Error("HARNESS_GATEWAY_PROTOCOL must be messages|responses|chat");
  return protocol;
};
const gatewayProvider = () => (gatewayProtocol() === "messages" ? "anthropic" : "openai");
const runnerReady = new Set<string>();
/**
 * The writer that registered the PR becomes a `paperclip_runner` agent afterwards, bound to the gateway connection.
 * A run resolves its AI account from the agent's `runtimeConfig.aiConnection`. Without that binding the native
 * provider gets no connection and Codex falls back to its own default endpoint with no key.
 */
export async function useRunnerWriter(stack: Stack) {
  // A real Runner starts for this writer: its writable state must be inside the disposable home, or nothing starts.
  assertRunnerStateInsideHome(stack.shared.home);
  const model = process.env.HARNESS_MODEL_ID!;
  if (!runnerReady.has(stack.companyId)) {
    const apiKey = readFileSync(process.env.HARNESS_GATEWAY_KEY_FILE!, "utf8").trim();
    await api("/instance/settings/experimental", { enableNativeRunner: true }, "PATCH");
    await api(`/companies/${stack.companyId}/ai-connections`, { provider: gatewayProvider(), method: "api_key", name: "Existing gateway",
      ownership: "shared", allAgents: true, apiKey, routing: { kind: "gateway", protocol: gatewayProtocol(),
        baseUrl: process.env.HARNESS_GATEWAY_BASE_URL, auth: "bearer", models: [{ id: model }] } });
    runnerReady.add(stack.companyId);
  }
  const config = process.env.HARNESS_WRITER_ADAPTER_CONFIG
    ? JSON.parse(process.env.HARNESS_WRITER_ADAPTER_CONFIG)
    : { provider: "pi_rpc", model: `${gatewayProvider()}/${model}`, piRpcThinkingLevel: process.env.HARNESS_THINKING ?? "high" };
  const [grant] = await stack.db`select g.id as grant_id, c.id as connection_id from tool_connections c
    join connection_grants g on g.connection_id = c.id and g.company_id = c.company_id
    where c.company_id=${stack.companyId} and c.connection_purpose = 'ai' order by c.created_at desc, g.id limit 1`;
  if (!grant) throw new Error("precondition failed: no AI connection grant for the writer");
  const aiConnection = { provider: gatewayProvider(), method: "api_key", mode: "shared", connectionId: grant.connection_id, grantId: grant.grant_id };
  await stack.db`update agents set adapter_type='paperclip_runner', adapter_config=${stack.db.json(config)},
    runtime_config=${stack.db.json({ heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 }, aiConnection })} where id=${stack.writer}`;
}
