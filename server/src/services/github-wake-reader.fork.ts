import { and, eq, gt, sql } from "drizzle-orm";
import { type Db, type issues, toolConnections, toolGatewayRateLimitCounters as counters } from "@paperclipai/db";
import { z } from "zod";
import { resolveManagedGitHubCredential, resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import { isGitHubAppConnection } from "./github-app-credentials.js";
import { createConcurrencyLimiter } from "./attention-summary-enrichment.js";
import { providerRetryAt } from "./provider-retry-after.js";
import { mapWithConcurrency } from "./tool-access/github-access-discovery.js";
import { secretService } from "./secrets.js";
import { checkVersions, RetryVersion, UnavailableVersion } from "./running-github.fork.js";
import { versionAnswer, type Fleet, type VersionAnswer, type VersionState } from "./running-versions.fork.js";
import type { Watch } from "./github-wake-name.fork.js";

type Principal = Pick<typeof issues.$inferSelect, "companyId" | "assigneeAgentId" | "responsibleUserId" | "id">;
export type GitHubWait = {
  version?: { fleet: Fleet; previous?: VersionState; initial: boolean };
  issue: Principal; watch: Watch; booking: string; started?: boolean; seen?: boolean; missingTooLong?: boolean };
type Login = { token: string; grantId: string; repository: string; connectionId: string; budget: string };
export type Observation =
  | VersionAnswer
  | { kind: "merged" | "closed" | "open" | "absent" | "running" }
  | { kind: "unreadable"; reason?: string }
  | { kind: "done"; conclusion: string }
  | { kind: "retry"; after?: number };
const retry = { kind: "retry" } as const;
const unreadable = { kind: "unreadable" } as const;

export function eventLine({ watch, missingTooLong }: GitHubWait, observation: Observation) {
  if (observation.kind === "merged" || observation.kind === "closed") return `${watch.name} was ${observation.kind}`;
  if (observation.kind === "version") return observation.message ?? null;
  const label = `${watch.check} on ${watch.sha?.slice(0, 7)}`;
  if (observation.kind === "done") return `${label} is done: ${observation.conclusion}`;
  if (observation.kind === "absent" && missingTooLong) return `GitHub doesn't show ${label} after 30 minutes`;
  return null;
}

// The saved repository list supplies spelling, NOT authority. Resolve each
// candidate as git does, scoped to the waiting assignee and responsible user.
// A short name must be unambiguous among *that principal's* installations.
async function loginFor(db: Db, issue: Principal, repository: string, signal: AbortSignal): Promise<Login | Observation> {
  const { companyId, assigneeAgentId: agentId, responsibleUserId } = issue;
  if (!agentId) return unreadable;
  // Without the task: a signed-in account's use is recorded with a reference to
  // it, and that record would wait for the lock this very booking holds.
  const context = { agentId, responsibleUserId };
  const qualified = repository.includes("/");
  const candidates = new Set<string>();
  if (qualified) candidates.add(repository);
  else {
    const rows = await db.select({ config: toolConnections.config }).from(toolConnections).where(and(
      eq(toolConnections.companyId, companyId), eq(toolConnections.enabled, true), eq(toolConnections.status, "active"),
      sql`${toolConnections.config}->>'sourceTemplateKey' = 'github'`,
    ));
    for (const row of rows) {
      for (const full of savedRepositories(row)) if (full.endsWith("/" + repository)) candidates.add(full);
    }
  }
  let selected: Omit<Login, "token"> | undefined;
  for (const full of candidates) {
    signal.throwIfAborted();
    const identity = await resolveManagedGitHubIdentitySelection(db, companyId, { ...context, repository: full });
    if (!identity.grant || !identity.connection) continue;
    if (!qualified || isGitHubAppConnection(identity.connection)) {
      if (!savedRepositories(identity.connection).includes(full)) continue;
    }
    if (selected) return unreadable;
    const config = identity.connection.config.methodConfig as Record<string, unknown> | undefined;
    const budget = isGitHubAppConnection(identity.connection)
      ? "installation:" + config?.installationId : "grant:" + identity.grant.id;
    selected = { repository: full, grantId: identity.grant.id, connectionId: identity.connection.id, budget };
  }
  if (!selected) return unreadable;
  signal.throwIfAborted();
  const result = await resolveManagedGitHubCredential(db, secretService(db), companyId, {
    ...context, repository: selected.repository,
  });
  if (result.temporary) return retry;
  if (!result.credential?.token || result.credential.grantId !== selected.grantId) return unreadable;
  return { ...selected, token: result.credential.token };
}

function savedRepositories(row: Pick<typeof toolConnections.$inferSelect, "config">) {
  const list = (row.config.methodConfig as Record<string, unknown> | undefined)?.repositories;
  return typeof list === "string" ? list.toLowerCase().split(/[,\n]/).map(s => s.trim())
    .filter(s => /^[a-z0-9][a-z0-9-]{0,38}\/[a-z0-9_.-]{1,100}$/.test(s)) : [];
}

type Question = { login: Login; waits: GitHubWait[]; watch: Watch; key: string };
type Deliver = (wait: GitHubWait, answer: Observation) => Promise<void>;

function field({ login, watch }: Question, i: number) {
  const [owner, repo] = login.repository.split("/");
  return `w${i}:repository(owner:"${owner}",name:"${repo}"){pullRequest(number:${watch.number}){state}}`;
}

function pullResult(raw: unknown): Observation {
  if (raw === null) return unreadable;
  const result = z.object({ pullRequest: z.object({ state: z.enum(["OPEN", "MERGED", "CLOSED"]) }).nullable() }).safeParse(raw);
  if (!result.success) return retry;
  const state = result.data.pullRequest?.state;
  return !state ? unreadable : { kind: state === "MERGED" ? "merged" : state === "CLOSED" ? "closed" : "open" };
}

function rateReset(headers: Headers, now: number) {
  const remaining = headers.get("x-ratelimit-remaining");
  const reset = remaining === "0" ? Number(headers.get("x-ratelimit-reset")) * 1000 : 0;
  return Math.max(providerRetryAt(headers.get("retry-after"), now) ?? 0, reset || 0);
}

async function query(token: string, batch: Question[], signal: AbortSignal, now: number): Promise<Observation[]> {
  const response = await fetch("https://api.github.com/graphql", {
    method: "POST", redirect: "error", signal,
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/vnd.github+json" },
    body: JSON.stringify({ query: `query { ${batch.map(field).join("\n")} }` }),
  });
  const after = rateReset(response.headers, now);
  if (!response.ok) {
    await response.body?.cancel();
    return batch.map(() => after > now || response.status === 429 || response.status >= 500
      ? { kind: "retry", after } : unreadable);
  }
  const body = await response.json() as { data?: Record<string, unknown>; errors?: { type?: string; path?: unknown[] }[] };
  return batch.map((_, index) => {
    const alias = "w" + index;
    const errors = body.errors?.filter(e => !e.path?.length || e.path[0] === alias) ?? [];
    if (errors.length) return errors.every(e => e.type === "NOT_FOUND" || e.type === "FORBIDDEN")
      ? unreadable : { kind: "retry", after };
    return pullResult(body.data?.[alias]);
  });
}

const checkPage = z.object({
  total_count: z.number().int().nonnegative(),
  check_runs: z.array(z.object({ name: z.string(), status: z.string(), conclusion: z.string().nullish() })),
});

function checkResult(watch: Watch, raw: unknown): Observation {
  const page = checkPage.safeParse(raw);
  if (!page.success) return retry;
  const { check_runs: runs, total_count: count } = page.data;
  if (runs.some(r => r.name !== watch.check)) return retry;
  // A partial page confirms a sighting but can hide an unfinished run.
  if (count > 100 || runs.length !== count) return runs.length ? { kind: "running" } : retry;
  if (!runs.length) return { kind: "absent" };
  if (runs.some(r => r.status !== "completed")) return { kind: "running" };

  const conclusions = [...new Set(runs.map(({ conclusion }) =>
    conclusion && /^[a-z_]+$/.test(conclusion) ? conclusion : "unknown"))];
  const primary = conclusions.find(c => !["success", "neutral", "skipped"].includes(c)) ?? conclusions[0]!;
  const other = conclusions.find(c => c !== primary);
  return { kind: "done", conclusion: other ? `${primary} (another run of it: ${other})` : primary };
}

// The combined status endpoint returns only the latest state per context.
// Retain no URLs, descriptions, or commit metadata alongside its validator.
const statusPage = z.object({
  total_count: z.number().int().nonnegative(),
  statuses: z.array(z.object({ context: z.string(), state: z.enum(["pending", "success", "failure", "error"]) })),
});
type CommitResult = Observation | {
  kind: "statuses"; complete: boolean; states: Map<string, string>;
};

function readStatuses(raw: unknown): CommitResult {
  const page = statusPage.safeParse(raw);
  if (!page.success) return retry;
  const { total_count, statuses } = page.data;
  const states = new Map(statuses.map(s => [s.context, s.state]));
  return { kind: "statuses", states, complete: total_count <= 100 && states.size === total_count };
}

function forName(result: CommitResult, watch: Watch): Observation {
  if (result.kind !== "statuses") return result;
  const state = result.states.get(watch.check!);
  if (!state) return result.complete ? { kind: "absent" } : retry;
  return state === "pending" ? { kind: "running" } : { kind: "done", conclusion: state };
}

// A server may be restarted or the next slot claimed by a peer. A validator
// is useful only together with its answer, for a still-live booking on this
// login. Never persist either, a credential, or a GitHub response body.
type Cached = { etag: string; answer: CommitResult };
const caches = new WeakMap<Db, Map<string, Map<string, Cached>>>();
function cacheFor(db: Db) {
  let cache = caches.get(db);
  if (!cache) caches.set(db, cache = new Map());
  return cache;
}

export function pruneGitHubChecks(db: Db, bookings: Set<string>) {
  const cache = cacheFor(db);
  for (const id of cache.keys()) if (!bookings.has(id)) cache.delete(id);
}

// The REST reserve applies to new bookings and to other polling servers too.
// Use a separate namespace in the gateway's expiring rate-limit windows;
// never put it on a task timer (which would silence its pulls as well).
// Admit checks in queue order. Otherwise a slower database connection can
// let later names jump ahead of work deferred from the last look.
const admit = createConcurrencyLimiter(1);
async function paused(db: Db, companyId: string, counterKey: string, now: number) {
  const rows = await db.select({ id: counters.id }).from(counters).where(and(
    eq(counters.companyId, companyId), eq(counters.counterKey, counterKey), gt(counters.resetAt, new Date(now)),
  )).limit(1);
  return rows.length > 0;
}

async function recordReserve(db: Db, companyId: string, counterKey: string, response: Response, now: number) {
  const remaining = response.headers.get("x-ratelimit-remaining");
  const after = remaining !== null && Number(remaining) < 3_000
    ? Number(response.headers.get("x-ratelimit-reset")) * 1000 : 0;
  if (after > now && after - now <= 86_400_000) {
    await db.insert(counters).values({
      companyId, counterKey, windowStartAt: new Date(now), windowMs: after - now,
      limit: 1, count: 1, resetAt: new Date(after),
    }).onConflictDoUpdate({
      target: [counters.companyId, counters.counterKey, counters.windowStartAt],
      set: { resetAt: sql`greatest(${counters.resetAt}, excluded.reset_at)` },
    });
  }
  return after;
}

async function readCommit(db: Db, q: Question, endpoint: "check-runs" | "status",
  signal: AbortSignal, now: number): Promise<CommitResult> {
  const { login, waits, watch, key } = q;
  const { companyId } = waits[0]!.issue;
  const counterKey = "github-monitor:" + login.budget;
  if (await admit(() => paused(db, companyId, counterKey, now))) return retry;
  signal.throwIfAborted();
  const cache = cacheFor(db);
  const previous = waits.map(w => cache.get(w.booking)?.get(key)).find(c => c !== undefined);
  const params = endpoint === "status" ? "per_page=100"
    : new URLSearchParams({ check_name: watch.check!, filter: "latest", per_page: "100" });
  const url = `https://api.github.com/repos/${login.repository}/commits/${watch.sha}/${endpoint}?${params}`;
  if (endpoint === "check-runs") for (const wait of waits) wait.started = true;
  const response = await fetch(url, {
    method: "GET", redirect: "error", signal,
    headers: { authorization: `Bearer ${login.token}`, accept: "application/vnd.github+json",
      ...(previous ? { "If-None-Match": previous.etag } : {}) },
  });
  const after = await recordReserve(db, companyId, counterKey, response, now);
  if (response.status === 304) return previous?.answer ?? retry;
  if (!response.ok) {
    await response.body?.cancel();
    const delay = providerRetryAt(response.headers.get("retry-after"), now);
    if (delay) return { kind: "retry", after: delay };
    return after > now || response.status === 429 || response.status >= 500 ? retry : unreadable;
  }
  const body = await response.json();
  const answer = endpoint === "status" ? readStatuses(body) : checkResult(watch, body);
  signal.throwIfAborted();
  const etag = response.headers.get("etag");
  for (const { booking } of waits) {
    if (etag && (answer.kind === "running" || answer.kind === "absent" || answer.kind === "statuses")) {
      let entries = cache.get(booking);
      if (!entries) cache.set(booking, entries = new Map());
      entries.set(key, { etag, answer });
    } else cache.get(booking)?.delete(key);
  }
  return answer;
}

// Share the cap with concurrent bookings. Start the ten seconds when the
// request gets a slot, not while it is queued. Bound even a stalled body.
const limit = 5;
const limited = createConcurrencyLimiter(limit);
async function request<T>(outer: AbortSignal, run: (signal: AbortSignal) => Promise<T>) {
  return limited(async () => {
    outer.throwIfAborted();
    const signal = AbortSignal.any([outer, AbortSignal.timeout(10_000)]);
    const stopped = new Promise<never>((_, reject) =>
      signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
    return Promise.race([run(signal), stopped]);
  });
}

async function readVersion(db: Db, q: Question, signal: AbortSignal, now: number): Promise<Observation> {
  const { login, watch } = q;
  const wait = q.waits[0]!;
  const { companyId } = wait.issue;
  const { fleet, previous, initial } = wait.version!;
  const counterKey = "github-monitor:" + login.budget;
  const get = (path: string) => request(signal, async s => {
    if (await admit(() => paused(db, companyId, counterKey, now))) throw new RetryVersion();
    s.throwIfAborted();
    const response = await fetch(`https://api.github.com/repos/${login.repository}/${path}`, {
      method: "GET", redirect: "error", signal: s,
      headers: { authorization: `Bearer ${login.token}`, accept: "application/vnd.github+json" },
    });
    const after = await recordReserve(db, companyId, counterKey, response, now);
    if (!response.ok) {
      await response.body?.cancel();
      const retryAt = providerRetryAt(response.headers.get("retry-after"), now);
      if (retryAt || after > now || response.status === 429 || response.status >= 500) {
        throw new RetryVersion(retryAt ?? (after > now ? after : undefined));
      }
      throw new UnavailableVersion();
    }
    return response.json();
  });
  try {
    wait.started = true;
    const scope = JSON.stringify([companyId, login.connectionId, login.grantId, login.repository]);
    const state = await checkVersions(db, watch, fleet, previous, scope, get);
    signal.throwIfAborted();
    const result = versionAnswer(watch, fleet, state, now, initial);
    // The individual commit pairs stay immutable, but an open pull can
    // acquire new commits before the next rollout or the delayed wake.
    if (state.open) { delete state.open; delete state.contains; }
    return result;
  } catch (error) {
    if (error instanceof UnavailableVersion) return { kind: "unreadable", reason: error.message };
    return { kind: "retry", after: error instanceof RetryVersion ? error.after : undefined };
  }
}

function principalKey({ issue, watch }: GitHubWait) {
  return JSON.stringify([issue.companyId, issue.assigneeAgentId, issue.responsibleUserId, watch.repository]);
}

// Recheck each audience after its response, not once at the end of the
// look. A grant may be revoked while other checks are still in flight.
async function authorized(db: Db, issue: Principal, login: Login) {
  const current = await resolveManagedGitHubIdentitySelection(db, issue.companyId, {
    agentId: issue.assigneeAgentId, responsibleUserId: issue.responsibleUserId, repository: login.repository,
  }).catch(() => null);
  return current?.grant?.id === login.grantId && current.connection?.id === login.connectionId
    && (!isGitHubAppConnection(current.connection) || savedRepositories(current.connection).includes(login.repository));
}

export async function lookAtGitHub(db: Db, waits: GitHubWait[], now: number, signal: AbortSignal, deliver: Deliver) {
  const principals = new Map<string, Promise<Login | Observation>>();

  // Enqueue the whole response before awaiting any one grantee. A later
  // check cannot overtake a merge for the last waiter in a large group.
  // Serialize writes to the same timer, not to unrelated tasks.
  const tails = new Map<string, Promise<void>>();
  const verify = createConcurrencyLimiter(limit);
  async function report(batch: Question[], answers: Observation[]) {
    const verified = new Map<string, Promise<boolean>>();
    const writes: Promise<void>[] = [];
    for (const [i, question] of batch.entries()) {
      const answer = answers[i]!;
      for (const wait of question.waits) {
        const write = (tails.get(wait.booking) ?? Promise.resolve()).then(async () => {
          // Recheck before sharing a result or recording a first sighting.
          // Unchanged polls have no effect and need no second login lookup.
          if (answer.kind === "version" || (answer.kind === "unreadable" && answer.reason) || eventLine(wait, answer) || (answer.kind === "running" && !wait.seen)) {
            const key = principalKey(wait);
            if (!verified.has(key)) verified.set(key, verify(() => authorized(db, wait.issue, question.login)));
            if (!await verified.get(key)) return deliver(wait, unreadable);
          }
          return deliver(wait, answer);
        });
        tails.set(wait.booking, write);
        writes.push(write);
      }
    }
    await Promise.all(writes);
  }

  // Authorize before deduplicating. Short and qualified names may denote
  // the same repository, but only for agents with the same login.
  async function questions(selected: GitHubWait[]) {
    const logins = await mapWithConcurrency(selected, limit, async wait => {
      if (signal.aborted) return retry;
      const key = principalKey(wait);
      if (!principals.has(key)) principals.set(key,
        request(signal, s => loginFor(db, wait.issue, wait.watch.repository, s)).catch(() => retry));
      return principals.get(key)!;
    });
    const groups = new Map<string, Question>();
    for (const [i, wait] of selected.entries()) {
      if (signal.aborted) break;
      const login = logins[i]!;
      if ("kind" in login) { await deliver(wait, login); continue; }
      const { watch } = wait;
      const key = wait.version ? JSON.stringify([wait.booking, watch.name])
        : JSON.stringify([login.grantId, login.repository, watch.number, watch.sha, watch.check]);
      const q = groups.get(key) ?? { login, watch, key, waits: [] as GitHubWait[] };
      q.waits.push(wait);
      groups.set(key, q);
    }
    return [...groups.values()];
  }

  const pulls = await questions(waits.filter(w => !w.version && w.watch.number));
  const byLogin = new Map<string, Question[][]>();
  for (const q of pulls) {
    const batches = byLogin.get(q.login.grantId) ?? [];
    if (!batches.length || batches.at(-1)!.length === 100) batches.push([]);
    batches.at(-1)!.push(q);
    byLogin.set(q.login.grantId, batches);
  }

  // Put pulls on the wire first. Neither a slow pull nor a slow check
  // holds up delivery of another request that has already answered.
  const readingPulls = mapWithConcurrency([...byLogin.values()].flat(), limit, async batch => {
    if (signal.aborted) return;
    const results = await request(signal, s => {
      for (const q of batch) for (const wait of q.waits) wait.started = true;
      return query(batch[0]!.login.token, batch, s, now);
    }).catch(() => null);
    if (results) await report(batch, results);
  });
  // Attach both handlers immediately, even while resolving check logins.
  const readingChecks = questions(waits.filter(w => !w.version && !w.watch.number)).then(checks => {
    // Share a single conditional read for the commit, not its conclusion.
    // An empty check page (including a validated 304) alone starts the read.
    const pages = new Map<string, Question & { read?: Promise<CommitResult> }>();
    const named = checks.map(q => {
      const key = JSON.stringify([q.login.grantId, q.login.repository, q.watch.sha]);
      let page = pages.get(key);
      if (!page) pages.set(key, page = { ...q, key, waits: [] });
      page.waits.push(...q.waits);
      return { q, page };
    });
    return mapWithConcurrency(named, limit, async ({ q, page }) => {
      if (signal.aborted) return;
      let answer = await request(signal, s => readCommit(db, q, "check-runs", s, now)).catch(() => retry);
      if (answer.kind === "absent") {
        page.read ??= request(signal, s => readCommit(db, page, "status", s, now)).catch(() => retry);
        // A login may read checks but not statuses. It still waits for a check that hasn't begun.
        const marks = await page.read;
        if (marks.kind !== "unreadable") answer = marks;
      }
      await report([q], [forName(answer, q.watch)]);
    });
  });
  const versions = questions(waits.filter(w => w.version)).then(groups =>
    mapWithConcurrency(groups, limit, async q => {
      if (!signal.aborted) await report([q], [await readVersion(db, q, signal, now)]);
    }));
  await Promise.all([readingPulls, readingChecks, versions]);
}
