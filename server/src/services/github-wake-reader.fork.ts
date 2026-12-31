import { and, eq, sql } from "drizzle-orm";
import { type Db, type issues, toolConnections } from "@paperclipai/db";
import { z } from "zod";
import { resolveManagedGitHubCredential, resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import { isGitHubAppConnection } from "./github-app-credentials.js";
import { secretService } from "./secrets.js";
import type { Watch } from "./github-wake-name.fork.js";

type Principal = Pick<typeof issues.$inferSelect, "companyId" | "assigneeAgentId" | "responsibleUserId" | "id">;
export type GitHubWait = { issue: Principal; watch: Watch };
type Login = { token: string; grantId: string; repository: string; connectionId: string };
type Observation =
  | { kind: "merged" | "closed" | "open" | "absent" | "running" | "unreadable" }
  | { kind: "done"; conclusion: string }
  | { kind: "retry"; after?: number };
const retry = { kind: "retry" } as const;
const unreadable = { kind: "unreadable" } as const;

export function eventLine(watch: Watch, observation: Observation, missingTooLong: boolean) {
  if (observation.kind === "merged" || observation.kind === "closed") return `${watch.name} was ${observation.kind}`;
  const label = `${watch.check} on ${watch.sha?.slice(0, 7)}`;
  if (observation.kind === "done") return `${label} is done: ${observation.conclusion}`;
  if (observation.kind === "absent" && missingTooLong) return `${label} didn't appear within 30 minutes`;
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
    selected = { repository: full, grantId: identity.grant.id, connectionId: identity.connection.id };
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

type Question = { repository: string; watch: Watch; waits: GitHubWait[] };
// GitHub limits each question to 500,000 possible nodes, not the
// number of matches we expect. Bound the two nested connections together.
const suitesPerCommit = 100;
const runsPerSuite = 10;
const maxNodes = 500_000;
const maxAliases = 100;
// Far below that limit GitHub stops working on a question by itself: every run
// of every commit then comes back as RESOURCE_LIMITS_EXCEEDED. Asked on
// December 31, 2026, it answered 5 commits with 100 suites each and 30 with
// about 16, and refused 8 and 40. So 500 suites a question, however full.
const maxSuites = 500;

function* batches(questions: Iterable<Question>) {
  let batch: Question[] = [];
  let nodes = 0;
  let suites = 0;
  for (const question of questions) {
    // Repository and pull/commit, then suites and the runs below each suite.
    const own = question.watch.number ? 0 : suitesPerCommit;
    const cost = 2 + own * (1 + runsPerSuite);
    if (batch.length >= maxAliases || nodes + cost > maxNodes || suites + own > maxSuites) {
      yield batch;
      batch = [];
      nodes = 0;
      suites = 0;
    }
    batch.push(question);
    nodes += cost;
    suites += own;
  }
  if (batch.length) yield batch;
}

function field({ repository, watch }: Question, i: number) {
  const [owner, repo] = repository.split("/");
  const check = JSON.stringify(watch.check);
  // GitHub can return no suites at all when checkName is supplied at
  // suite level, even for a commit with matching runs from multiple apps.
  const selection = watch.number ? `pullRequest(number:${watch.number}){state}`
    : `object(oid:"${watch.sha}"){... on Commit {oid checkSuites(first:${suitesPerCommit}){
      pageInfo{hasNextPage} nodes{checkRuns(first:${runsPerSuite},filterBy:{checkName:${check},checkType:LATEST}){
        pageInfo{hasNextPage} nodes{name status conclusion}
      }}
    }}}`;
  return `w${i}:repository(owner:"${owner}",name:"${repo}"){${selection}}`;
}

const page = z.object({ hasNextPage: z.boolean() });
const commitResult = z.object({ object: z.object({
  oid: z.string(),
  checkSuites: z.object({
    pageInfo: page,
    nodes: z.array(z.object({ checkRuns: z.object({
      pageInfo: page,
      nodes: z.array(z.object({ name: z.string(), status: z.string(), conclusion: z.string().nullish() })),
    }) })),
  }),
}) });

function interpret(watch: Watch, raw: unknown): Observation {
  if (raw === null) return unreadable;
  if (watch.number) {
    const result = z.object({ pullRequest: z.object({ state: z.enum(["OPEN", "MERGED", "CLOSED"]) }).nullable() }).safeParse(raw);
    if (!result.success) return retry;
    const state = result.data.pullRequest?.state;
    return !state ? unreadable : { kind: state === "MERGED" ? "merged" : state === "CLOSED" ? "closed" : "open" };
  }
  if (raw && typeof raw === "object" && "object" in raw && raw.object === null) return unreadable;
  const result = commitResult.safeParse(raw);
  if (!result.success || result.data.object.oid !== watch.sha) return retry;
  const suites = result.data.object.checkSuites;
  const runs = suites.nodes.flatMap(s => s.checkRuns.nodes).filter(r => r.name === watch.check);
  // A partial page can hide a running job, even when a visible job
  // succeeded. Remember sightings, but prove neither completion nor absence.
  if (suites.pageInfo.hasNextPage || suites.nodes.some(s => s.checkRuns.pageInfo.hasNextPage)) {
    return runs.length ? { kind: "running" } : retry;
  }
  if (!runs.length) return { kind: "absent" };
  if (runs.some(r => r.status !== "COMPLETED")) return { kind: "running" };

  const conclusions = [...new Set(runs.map(({ conclusion }) =>
    conclusion && /^[A-Z_]+$/.test(conclusion) ? conclusion.toLowerCase() : "unknown"))];
  const primary = conclusions.find(c => !["success", "neutral", "skipped"].includes(c)) ?? conclusions[0]!;
  const other = conclusions.find(c => c !== primary);
  return { kind: "done", conclusion: other ? `${primary} (another run of it: ${other})` : primary };
}

function rateReset(headers: Headers, now: number) {
  const retryAfter = headers.get("retry-after");
  const delay = retryAfter && /^\d+$/.test(retryAfter) ? now + Number(retryAfter) * 1000 : Date.parse(retryAfter ?? "");
  const reset = headers.get("x-ratelimit-remaining") === "0" ? Number(headers.get("x-ratelimit-reset")) * 1000 : 0;
  return Math.max(Number.isFinite(delay) ? delay : 0, reset || 0);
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
  return batch.map(({ watch }, index) => {
    const alias = "w" + index;
    const errors = body.errors?.filter(e => !e.path?.length || e.path[0] === alias) ?? [];
    if (errors.length) return errors.every(e => e.type === "NOT_FOUND" || e.type === "FORBIDDEN")
      ? unreadable : { kind: "retry", after };
    return interpret(watch, body.data?.[alias]);
  });
}

// Authorize before deduplicating. No credentials, provider errors or response
// text leave this pass; the only durable outputs are states and dates.
export async function lookAtGitHub(db: Db, waits: GitHubWait[], now: number, signal: AbortSignal) {
  const principalKey = ({ issue, watch }: GitHubWait) =>
    JSON.stringify([issue.companyId, issue.assigneeAgentId, issue.responsibleUserId, watch.repository]);
  const answers = new Map<GitHubWait, Observation>();
  const principals = new Map<string, Login | Observation>();
  const groups = new Map<string, { token: string; questions: Map<string, Question> }>();
  for (const wait of waits) {
    if (signal.aborted) break;
    const { issue, watch } = wait;
    const key = principalKey(wait);
    const login = principals.get(key) ?? await loginFor(db, issue, watch.repository, signal).catch(() => retry);
    principals.set(key, login);
    if ("kind" in login) { answers.set(wait, login); continue; }
    const group = groups.get(login.grantId) ?? { token: login.token, questions: new Map<string, Question>() };
    groups.set(login.grantId, group);
    const id = JSON.stringify([login.repository, watch.number, watch.sha, watch.check]);
    const question = group.questions.get(id) ?? { repository: login.repository, watch, waits: [] };
    question.waits.push(wait);
    group.questions.set(id, question);
  }
  for (const { token, questions } of groups.values()) {
    let pause = 0;
    for (const batch of batches(questions.values())) {
      if (signal.aborted) break;
      const results = pause > now ? [] : await query(token, batch, signal, now).catch(() => []);
      batch.forEach((question, i) => {
        const observation = results[i] ?? { kind: "retry", after: pause } as const;
        if (observation.kind === "retry") pause = Math.max(pause, observation.after ?? 0);
        for (const wait of question.waits) answers.set(wait, observation);
      });
    }
  }
  // A grant or its repository selection may have changed during the request.
  // Recheck each distinct audience, not just the first agent in the batch.
  const verified = new Map<string, boolean>();
  for (const [wait, result] of answers) {
    if (result.kind === "unreadable" || result.kind === "retry") continue;
    const key = principalKey(wait);
    const login = principals.get(key);
    if (!login || "kind" in login) continue;
    if (!verified.has(key)) {
      const issue = wait.issue;
      const current = await resolveManagedGitHubIdentitySelection(db, issue.companyId, {
        agentId: issue.assigneeAgentId, responsibleUserId: issue.responsibleUserId, repository: login.repository,
      }).catch(() => null);
      verified.set(key, current?.grant?.id === login.grantId && current.connection?.id === login.connectionId
        && (!isGitHubAppConnection(current.connection) || savedRepositories(current.connection).includes(login.repository)));
    }
    if (!verified.get(key)) answers.set(wait, unreadable);
  }
  return answers;
}
