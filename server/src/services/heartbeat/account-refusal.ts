import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, toolConnections, type Db } from "@paperclipai/db";
import { isUuidLike, readProviderFailure } from "@paperclipai/shared";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";
import { ACCOUNT_WAIT_MESSAGE, accountActive, accountWait, connectionPacing, lockConnections, readConnections, releaseConnectionWork, signalAccounts,
  type AccountWait } from "./connection-wait.js";

/**
 * A driver can say that the account was refused, and not the task. One such refusal can pass by itself, so work goes on. Only
 * when several tasks were refused over a quarter of an hour, on a model that answered before, and nothing on the account has
 * answered since, new work on it waits, and one task at a time tests whether it answers again. The answer that ends the wait can
 * be the last one: until something on the account has answered once more, one refusal brings the wait back.
 *
 * Each refusal is noted on the connection, so a start reads one row. Old runs are read when enough refusals are together, by the
 * account's worker during a wait and until the account has answered twice after it, and at a refusal in that time. The saved events
 * of the runs decide, not the order in which their notes arrive here.
 */
type Run = typeof heartbeatRuns.$inferSelect;
export type Account = { companyId: string; connectionId: string; grantId: string };
type Refusal = { run: string; task: string; model: string; at: number };
type Config = Record<string, unknown>;
/** What is noted of an account that isn't refused now. `answered` is there after a wait while the answer that ended it is the only
 * one: answers count from that moment on. `blocked` is there while tasks can still be found that the wait's refusals have blocked,
 * by attempts that began before `until`. */
type Notes = { refusals: Refusal[]; answered?: number; blocked?: { since: number; until: number } };
/** Enough to find the first ones again after an answer; an outage of hundreds of tasks must not fill the row. */
const MAX_NOTED_TASKS = 20;

export const isAccountRefusal = (failure: unknown) => {
  const parsed = readProviderFailure(failure);
  return parsed?.provider === "pi_rpc" && parsed.providerCode === "account_refused";
};

const noted = (config: Config, grantId: string): Notes => {
  const notes = (config.aiRefusals as Record<string, Partial<Notes>> | undefined)?.[grantId];
  return { refusals: Array.isArray(notes?.refusals) ? notes.refusals : [], answered: notes?.answered, blocked: notes?.blocked };
};
const tasksOf = (refusals: Refusal[]) => new Set(refusals.map(refusal => refusal.task)).size;
const first = (refusals: Refusal[]) => Math.min(...refusals.map(refusal => refusal.at));
/** When these refusals are enough for a wait, or null while too few tasks were refused. */
const waitFrom = (refusals: Refusal[]) => tasksOf(refusals) < connectionPacing.tasks ? null : first(refusals) + connectionPacing.interval;

async function save(tx: Db, account: Account, state: AccountWait | Notes) {
  await tx.update(toolConnections).set({ config: "refusals" in state && state.refusals.length === 0 && state.answered === undefined && !state.blocked
    ? sql`${toolConnections.config} #- array['aiRefusals', ${account.grantId}::text]`
    : sql`${toolConnections.config} || jsonb_build_object('aiRefusals', coalesce(${toolConnections.config}->'aiRefusals', '{}'::jsonb)
        || jsonb_build_object(${account.grantId}::text, ${JSON.stringify(state)}::jsonb))`,
  }).where(and(eq(toolConnections.companyId, account.companyId), eq(toolConnections.id, account.connectionId)));
}

/** Runs `change` on the connection's current settings. A hold by hand comes first: under it nothing here changes. */
async function locked<T>(db: Db, account: Account, change: (tx: Db, config: Config) => Promise<T>): Promise<T | null> {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await tx.execute(sql`set local lock_timeout = '2s'`);
    const [connection] = await lockConnections(tx, account.companyId, [account.connectionId]);
    return connection && !connection.config.aiWorkHold ? change(tx, connection.config) : null;
  });
}

const model = sql`r.runner_profile_json #>> '{nativeExecutionInput,provider,model}'`;
const onAccount = (account: Account) => sql`r.company_id = ${account.companyId}
  and r.context_snapshot #>> '{aiConnection,grantId}' = ${account.grantId}`;
// A usage report without output also follows a refusal, and "Stopped." is what the driver says when a person stops a turn that
// has said nothing. Measured output, or other words of the assistant, came from the account.
const answers = sql`e.company_id = r.company_id and e.run_id = r.id and e.payload #>> '{prpEvent,sourceKind}' = 'runner' and (
  (e.event_type = 'usage.reported' and jsonb_typeof(e.payload #> '{prpEvent,payload,runDelta,outputTokens}') = 'number'
    and e.payload #> '{prpEvent,payload,runDelta,outputTokens}' > '0'::jsonb)
  or (e.event_type = 'item.completed' and (
    (e.payload #>> '{prpEvent,payload,kind}' = 'agentMessage' and btrim(e.payload #>> '{prpEvent,payload,text}', E' \\n\\r\\t') not in ('', 'Stopped.'))
    or (e.payload #>> '{prpEvent,payload,kind}' = 'usage' and jsonb_typeof(e.payload #> '{prpEvent,payload,usage,runDelta,outputTokens}') = 'number'
      and e.payload #> '{prpEvent,payload,usage,runDelta,outputTokens}' > '0'::jsonb))))`;
/** A run without such events, such as a command line harness, answered when it succeeded. */
const answeredAtEnd = sql`case when r.status = 'succeeded' and not exists (select 1 from ${heartbeatRunEvents} e where ${answers}) then r.finished_at end`;

/**
 * The answers on the account after that moment, whatever run and model they came from: the first, the last and how many. One answer
 * of a provider leaves its usage and its text. When the turn ends, its last usage comes once more, with the same total.
 */
async function answersSince(db: Db, account: Account, since: number) {
  const from = sql`${new Date(since).toISOString()}::timestamptz`;
  const [row] = await db.execute(sql`
    select extract(epoch from min(first)) * 1000 as first, extract(epoch from max(last)) * 1000 as last, sum(answers)::int as count from (
      select coalesce(event.first, ${answeredAtEnd}) as first, coalesce(event.last, ${answeredAtEnd}) as last, coalesce(event.answers, 1) as answers
      from ${heartbeatRuns} r left join lateral (select min(at) as first, max(at) as last,
          coalesce(nullif(case when exists (select 1 from ${heartbeatRunEvents} e where e.company_id = r.company_id and e.run_id = r.id
            and e.event_type in ('turn.completed', 'turn.failed', 'turn.interrupted', 'turn.cancelled')) then count(distinct total) else count(total) end, 0), count(*)) as answers
        from (select e.created_at as at, coalesce(e.payload #> '{prpEvent,payload,runDelta,outputTokens}', e.payload #> '{prpEvent,payload,usage,runDelta,outputTokens}') as total
          from ${heartbeatRunEvents} e where ${answers} and e.created_at > ${from}) answer having count(*) > 0) event on true
      where ${onAccount(account)} and (r.status in ('queued', 'running') or r.finished_at > ${from})
    ) answer where first > ${from}`);
  return row?.count ? { first: Number(row.first), last: Number(row.last), count: Number(row.count) } : null;
}

/** Whether this model ever answered on this account. If not, a refusal can as well mean a wrong model name. */
export async function hasAnswered(db: Db, account: Account, name: string) {
  // An account in use answered a short while ago. The whole history is read only for a model that is not among the newest runs.
  const newest = sql`(select * from ${heartbeatRuns} where company_id = ${account.companyId} and finished_at is not null order by finished_at desc limit 500)`;
  for (const runs of [newest, sql`${heartbeatRuns}`]) {
    const [found] = await db.execute(sql`select 1 from ${runs} r where ${onAccount(account)} and ${model} = ${name}
      and (r.status = 'succeeded' or exists (select 1 from ${heartbeatRunEvents} e where ${answers})) limit 1`);
    if (found) return true;
  }
  return false;
}

/** The refusals that still count: nothing answered after them, and their model answered before. */
async function standing(db: Db, account: Account, refusals: Refusal[]) {
  const answers = await answersSince(db, account, first(refusals));
  const left = refusals.filter(refusal => !answers || refusal.at > answers.last);
  if (tasksOf(left) < connectionPacing.tasks) return left;
  const known = new Map<string, boolean>();
  for (const { model: name } of left) if (!known.has(name)) known.set(name, await hasAnswered(db, account, name));
  return left.filter(refusal => known.get(refusal.model));
}

async function openWait(tx: Db, account: Account, refusals: Refusal[], { blocked }: Notes): Promise<AccountWait> {
  const since = first(refusals);
  // The last refused call was the last test, however long ago that was.
  const wait: AccountWait = { open: true, id: randomUUID(), since, next: Math.max(...refusals.map(refusal => refusal.at)) + connectionPacing.interval,
    ...(blocked ? { blocked: blocked.since } : {}) };
  await signalAccounts(tx, account.companyId);
  await save(tx, account, wait);
  // Groups that an earlier answer let go and that haven't started yet wait again.
  await tx.execute(sql`update ${heartbeatRuns} set scheduled_retry_at = null, error_code = 'account_refused_wait', error = ${ACCOUNT_WAIT_MESSAGE},
    updated_at = now() where company_id = ${account.companyId} and status = 'scheduled_retry' and scheduled_retry_at is not null
      and result_json #>> '{connectionWait,grantId}' = ${account.grantId}`);
  return wait;
}

/** Opens the wait when the noted refusals are enough for one. It reads old runs before it takes the lock, never under it. */
async function judge(db: Db, account: Account, refusals: Refusal[]): Promise<AccountWait | null> {
  if ((waitFrom(refusals) ?? Infinity) > Date.now()) return null;
  const kept = new Set((await standing(db, account, refusals)).map(refusal => refusal.run));
  const judged = new Set(refusals.map(refusal => refusal.run));
  return locked(db, account, async (tx, config) => {
    const open = accountWait(config, account.grantId);
    if (open) return open;
    // An answer or another refusal can have been noted meanwhile.
    const now = noted(config, account.grantId);
    const counted = now.refusals.filter(refusal => kept.has(refusal.run));
    if ((waitFrom(counted) ?? Infinity) <= Date.now()) return openWait(tx, account, counted, now);
    if (kept.size < judged.size) await save(tx, account, { ...now, refusals: now.refusals.filter(refusal => kept.has(refusal.run) || !judged.has(refusal.run)) });
    return null;
  });
}

const probing = async (db: Db, account: Account, wait: AccountWait) => Boolean(wait.probe && (await db.execute(sql`select 1 from ${heartbeatRuns}
  where company_id = ${account.companyId} and id = ${wait.probe} and status in ('queued', 'running')`)).length);

/** A person's message or Retry starts its task at once, also while a test is under way. */
async function startedByPerson(db: Db, run: Run) {
  const context = run.contextSnapshot ?? {};
  const recheck = context.providerLimitRecheck as { reason?: string; requestedAt?: string } | undefined;
  // A later run inherits this context. Only what came after its own creation asked for this run.
  if ([recheck?.reason === "user_reply" && recheck.requestedAt, context.retryNowRequestedByActorType === "user" && context.retryNowRequestedAt]
    .some(at => typeof at === "string" && Date.parse(at) >= run.createdAt.getTime())) return true;
  const receipt = typeof context.taskRetryRequestId === "string" ? context.taskRetryRequestId : run.wakeupRequestId;
  const rows = receipt && isUuidLike(receipt) ? await db.execute(sql`select 1 from agent_wakeup_requests where company_id = ${run.companyId} and id = ${receipt}
    and requested_by_actor_type = 'user' and payload #>> '{taskRetry,initiatedBy}' is null
    and reason in ('task_retry', 'issue_commented', 'issue_comment_mentioned', 'issue_reopened_via_comment')`) : [];
  return rows.length > 0;
}

/** A broken request gets its usual second attempt, also while the account is refused. It says nothing about the account. */
async function retriesBrokenRequest(db: Db, account: Account, run: Run) {
  const retry = run.contextSnapshot?.nativeStatusRetry as { cause?: string; sourceRunId?: string } | undefined;
  if (run.contextSnapshot?.source !== "native_status_decision" || retry?.cause !== "native_run_failed" || !isUuidLike(retry.sourceRunId)) return false;
  const rows = await db.execute(sql`select 1 from ${heartbeatRuns} r where ${onAccount(account)} and r.id = ${retry.sourceRunId}
    and r.issue_id = ${run.issueId} and r.agent_id = ${run.agentId} and r.status = 'failed'
    and r.result_json #>> '{providerFailure,category}' = 'invalid_request'
    and r.result_json #>> '{providerFailure,providerCode}' is distinct from 'account_refused'`);
  return rows.length > 0;
}

/** Whether this run has to wait for its account. When a test is due, the first run that asks is the test. */
export async function mustWaitForAccount(db: Db, account: Account, config: Config, run: Run): Promise<boolean> {
  const wait = accountWait(config, account.grantId) ?? await judge(db, account, noted(config, account.grantId).refusals).catch((err: unknown) => {
    // Without its history the account counts as one that works.
    logger.warn({ ...boundedErrorFields(err), runId: run.id }, "account refusals unavailable before dispatch");
    return null;
  });
  if (!wait || wait.probe === run.id || await startedByPerson(db, run) || await retriesBrokenRequest(db, account, run)) return false;
  // Nothing tests an account that is gone. The own setup of new work tells the person what is missing.
  if (!await accountActive(db, account.companyId, account.grantId)) return false;
  if (wait.next > Date.now()) return true;
  return locked(db, account, async (tx, current) => {
    const due = accountWait(current, account.grantId);
    if (!due) return false;
    if (due.next > Date.now() || await probing(tx, account, due)) return true;
    await signalAccounts(tx, account.companyId);
    await save(tx, account, { ...due, probe: run.id, next: Date.now() + connectionPacing.interval });
    return false;
  }).then(result => result ?? true, () => true);
}

/** Notes a run whose account was refused, by the time of the refusal and not of this note. */
export async function noteRefusal(db: Db, companyId: string, runId: string) {
  const [row] = await db.execute(sql`select g.id as grant_id, g.connection_id, coalesce(r.issue_id, r.native_issue_id) as task, ${model} as model,
      extract(epoch from coalesce((select max(e.created_at) from ${heartbeatRunEvents} e
        where e.company_id = r.company_id and e.run_id = r.id and e.event_type = 'turn.failed'), r.finished_at)) * 1000 as at
    from ${heartbeatRuns} r join connection_grants g on g.company_id = r.company_id and g.id::text = r.context_snapshot #>> '{aiConnection,grantId}'
    where r.company_id = ${companyId} and r.id = ${runId} and r.context_snapshot->'aiRouterSelection' is null`);
  if (!row?.task || !row.model || !row.at) return;
  const account = { companyId, connectionId: String(row.connection_id), grantId: String(row.grant_id) };
  const refusal: Refusal = { run: runId, task: String(row.task), model: String(row.model), at: Math.floor(Number(row.at)) };
  const { answered } = noted((await readConnections(db, companyId, [account.connectionId])).get(account.connectionId) ?? {}, account.grantId);
  const answers = answered === undefined ? null : await answersSince(db, account, answered);
  // Nothing has answered since the answer that ended the wait. The model has to have answered before, as for every wait.
  const again = answers?.count === 1 && refusal.at > answers.first && await hasAnswered(db, account, refusal.model);
  await locked(db, account, async (tx, config) => {
    if (accountWait(config, account.grantId)) return;
    const notes = noted(config, account.grantId);
    if (again && notes.answered === answered) { await openWait(tx, account, [refusal], notes); return; }
    const before = notes.refusals, earliest = before.find(other => other.task === refusal.task);
    if (before.some(other => other.run === runId) || (!earliest && tasksOf(before) >= MAX_NOTED_TASKS)) return;
    // The first and the last refusal of a task are enough.
    const refusals = [...before.filter(other => other.task !== refusal.task || other === earliest), refusal];
    if (waitFrom(refusals) !== null) await signalAccounts(tx, companyId);
    await save(tx, account, { ...notes, refusals });
  });
}

/** Takes the answer of a run into account: of one saved event, or of the whole run when it left none. Every answer counts. */
export async function accountAnswered(db: Db, companyId: string, runId: string, seq?: number) {
  const [row] = await db.execute(sql`select g.id as grant_id, g.connection_id, c.config, extract(epoch from ${seq === undefined ? answeredAtEnd
      : sql`(select e.created_at from ${heartbeatRunEvents} e where e.seq = ${seq} and ${answers})`}) * 1000 as at
    from ${heartbeatRuns} r join connection_grants g on g.company_id = r.company_id and g.id::text = r.context_snapshot #>> '{aiConnection,grantId}'
      join tool_connections c on c.company_id = g.company_id and c.id = g.connection_id
    where r.company_id = ${companyId} and r.id = ${runId} and c.config->'aiRefusals' ? g.id::text and not c.config ? 'aiWorkHold'`);
  if (!row?.at) return;
  const account = { companyId, connectionId: String(row.connection_id), grantId: String(row.grant_id) };
  // Nothing to change, so no lock either.
  if (!accountWait(row.config as Config, account.grantId) && noted(row.config as Config, account.grantId).refusals.length === 0) return;
  await answeredAt(db, account, Number(row.at)).catch(async (err: unknown) => {
    // The answer itself is saved. The account's worker finds it there.
    logger.warn({ ...boundedErrorFields(err), runId }, "answer of a refused account left for its next check");
    await db.transaction(tx => signalAccounts(tx as unknown as Db, companyId));
  });
}

/** Returns whether this answer has ended a wait. */
async function answeredAt(db: Db, account: Account, at: number) {
  return locked(db, account, async (tx, config) => {
    const wait = accountWait(config, account.grantId);
    if (!wait) {
      const notes = noted(config, account.grantId);
      await save(tx, account, { ...notes, refusals: notes.refusals.filter(refusal => refusal.at > at) });
      return false;
    }
    const from = wait.lifted ?? wait.since;
    if (at <= from) return false;
    // The worker lets the tasks go on that the refusals have blocked, also when it hasn't looked since.
    await signalAccounts(tx, account.companyId);
    await save(tx, account, { refusals: [], answered: from, blocked: { since: wait.blocked ?? wait.since, until: Date.now() } });
    await releaseConnectionWork(tx, account.companyId, account.connectionId, account.grantId);
    return true;
  });
}

/** After a person has signed in again, the next test is due now, also while the last one is still at work on the old sign-in. */
export async function accountSignedIn(tx: Db, account: Account) {
  const [connection] = await lockConnections(tx, account.companyId, [account.connectionId]);
  const wait = connection && accountWait(connection.config, account.grantId);
  if (!wait) return;
  await signalAccounts(tx, account.companyId);
  await save(tx, account, { ...wait, next: Date.now(), probe: undefined });
}

/** Reacts to a saved event of a run. It never stops the run: what fails here is found again in the saved events. */
export async function observeAccount(db: Db, run: { companyId: string; runId: string },
  event: { eventType: string; sourceKind: string; payload: Record<string, unknown> }, seq: number) {
  if (event.sourceKind !== "runner") return;
  try {
    if (event.eventType === "turn.failed") {
      if (isAccountRefusal((event.payload.error as { providerFailure?: unknown } | undefined)?.providerFailure)) await noteRefusal(db, run.companyId, run.runId);
    } else if (event.eventType === "usage.reported" || (event.eventType === "item.completed" && ["agentMessage", "usage"].includes(String(event.payload.kind)))) {
      await accountAnswered(db, run.companyId, run.runId, seq);
    }
  } catch (err) {
    logger.warn({ ...boundedErrorFields(err), runId: run.runId }, "account state not updated from a run event");
  }
}

/** Lets the tasks go on that refusals of this account have blocked since then, by attempts that began before `until`. */
type Restore = (blocked: { since: number; until?: number }) => Promise<void>;

/**
 * One check of the account's worker: it opens a wait that is due, ends one that was answered, lets blocked tasks go on and starts the
 * next test. Returns when to look again. Whatever changes an account that is gone, or on hold by hand, calls the worker by itself.
 */
export async function checkAccount(db: Db, account: Account, restore: Restore): Promise<number | null> {
  const config = (await readConnections(db, account.companyId, [account.connectionId])).get(account.connectionId);
  if (!config || config.aiWorkHold || !await accountActive(db, account.companyId, account.grantId)) return null;
  let wait = accountWait(config, account.grantId);
  if (!wait) {
    const notes = noted(config, account.grantId), from = waitFrom(notes.refusals);
    if (from !== null && from <= Date.now()) wait = await judge(db, account, notes.refusals);
    if (!wait) {
      const next = Math.min(await afterWait(db, account, notes, restore), from !== null && from > Date.now() ? from : Infinity);
      return next === Infinity ? null : next;
    }
  }
  const answers = await answersSince(db, account, wait.lifted ?? wait.since);
  if (answers) return await answeredAt(db, account, answers.first) ? checkAccount(db, account, restore) : Date.now() + 60_000;
  await restore({ since: wait.blocked ?? wait.since });
  if (wait.next > Date.now()) return wait.next;
  const asked = await locked(db, account, async (tx, current) => {
    const due = accountWait(current, account.grantId);
    if (!due || due.next > Date.now() || await probing(tx, account, due)) return [];
    // The next task that nobody has asked yet, first of an agent with nothing else to do. Whichever starts first is the test, so a
    // task that finds no free place doesn't keep the others from it.
    await notifyScheduledRetryDispatch(tx, { companyId: account.companyId });
    return tx.execute(sql`update ${heartbeatRuns} set scheduled_retry_at = now(), error = null, error_code = null, updated_at = now() where id = (
      select r.id from ${heartbeatRuns} r join agents a on a.id = r.agent_id and a.company_id = r.company_id
      where r.company_id = ${account.companyId} and r.status = 'scheduled_retry' and r.scheduled_retry_at is null
        and r.result_json #>> '{connectionWait,grantId}' = ${account.grantId} and a.status not in ('paused', 'terminated', 'pending_approval')
      order by (select count(*) from ${heartbeatRuns} busy where busy.agent_id = r.agent_id and busy.status in ('queued', 'running')), r.created_at, r.id
      limit 1) returning id`);
  });
  return Date.now() + (asked?.length ? 60_000 : connectionPacing.interval);
}

/** What is left to do after a wait. Returns when to look again. */
async function afterWait(db: Db, account: Account, { answered, blocked }: Notes, restore: Restore) {
  // An attempt that was at the provider when the wait ended can still be refused and block its task a little later.
  if (blocked) await restore(blocked);
  const restoring = blocked && Date.now() < blocked.until + connectionPacing.interval;
  const once = answered !== undefined && ((await answersSince(db, account, answered))?.count ?? 0) < 2;
  if ((blocked && !restoring) || (answered !== undefined && !once)) await locked(db, account, async (tx, config) => {
    const notes = noted(config, account.grantId);
    if (accountWait(config, account.grantId) || notes.answered !== answered || notes.blocked?.until !== blocked?.until) return;
    await save(tx, account, { ...notes, ...(restoring ? {} : { blocked: undefined }), ...(once ? {} : { answered: undefined }) });
  });
  return restoring ? Date.now() + 60_000 : once ? Date.now() + connectionPacing.interval : Infinity;
}
