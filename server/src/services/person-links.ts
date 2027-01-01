import { randomBytes, randomUUID } from "node:crypto";
import { and, asc, count, desc, eq, gt, inArray, isNull, lte, or, sql } from "drizzle-orm";
import { z } from "zod";
import { PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS } from "@paperclipai/shared";
import {
  authSessions, authUsers, primaryAgentLinks, companies as companyTable, companyMemberships, personLinkAudit, personLinkPins, personLinks as links, type Db, type PersonLinkSelection, type PersonLinkState,
} from "@paperclipai/db";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { endPersonCompanyLinks, primaryAgentLinksEnabled, primaryAgentLinksKillSwitchOn } from "./primary-agent-links.js";
import { attachedHalf, sha256Hex } from "./primary-agent-link-trust.js";
import { approved, login, outcome, send, type LinkCall } from "./person-link-exchange.js";

export const windowMs = 15 * 60_000;
export const token = () => randomBytes(32).toString("base64url");
type Row = typeof links.$inferSelect;
type Change = Partial<typeof links.$inferInsert>;
type By = "person" | "peer" | "system";
const active: PersonLinkState[] = ["waiting", "decided", "confirmed", "linked"];
const open: PersonLinkState[] = ["started", "visiting", "bound", "preview"];
const expired = (row: Row) => row.deadline.getTime() <= Date.now();
const proofGone = { challenge: null, codeHash: null };
const day = 86_400_000;
const closed = { ...proofGone, round: null };
const credentialsGone = { ...closed, cookieHash: null, sessionId: null };
const privateGone = { ...credentialsGone, otherName: null, otherEmail: null, companies: [], selection: [] };

export async function on(db: Db) {
  return await primaryAgentLinksEnabled(db) && !await primaryAgentLinksKillSwitchOn(db);
}

export async function session(db: Db, userId: string, sessionId: string | null) {
  if (!sessionId) return null;
  const [found] = await db.select({
    account: { id: authUsers.id, name: authUsers.name, email: authUsers.email },
    createdAt: authSessions.createdAt, id: authSessions.id,
  }).from(authSessions).innerJoin(authUsers, eq(authUsers.id, authSessions.userId)).where(and(
    eq(authSessions.id, sessionId), eq(authSessions.userId, userId), gt(authSessions.expiresAt, new Date()),
  ));
  return found ?? null;
}
export type Person = NonNullable<Awaited<ReturnType<typeof session>>>;

// A notice may outlive both the browser session and the link row. Keep
// only a purpose-specific digest, never the session ID, on the audit event.
const noticeSession = (id: string) => sha256Hex("person-link-notice:" + id);

async function audit(tx: Db, row: Row, actor: By, pressedBy?: string) {
  await tx.insert(personLinkAudit).values({
    step: row.step, id: row.id, userId: row.userId, peerHash: sha256Hex(row.peer), state: row.state, actor,
    sessionHash: pressedBy ? noticeSession(pressedBy) : null,
  });
  await trimAudit(tx, row.userId);
  return row;
}

async function trimAudit(tx: Db, userId: string) {
  const excess = tx.select({ event: personLinkAudit.event }).from(personLinkAudit)
    .where(eq(personLinkAudit.userId, userId)).orderBy(desc(personLinkAudit.at), desc(personLinkAudit.event)).offset(4096);
  await tx.delete(personLinkAudit).where(inArray(personLinkAudit.event, excess));
}

// The committed outcome is the notice. Only expose an opaque event ID and
// state; the global app shell doesn't need company or remote account details.
// An end supersedes its confirmation, even if the login hasn't visited since.
export async function nextNotice(db: Db, person: Person) {
  const userId = person.account.id;
  const digest = noticeSession(person.id);
  const [notice] = await db.select({ event: personLinkAudit.event, state: personLinkAudit.state })
    .from(personLinkAudit).where(and(
      eq(personLinkAudit.userId, userId), inArray(personLinkAudit.state, ["linked", "ended"]),
      sql`not exists (
        select 1 from person_link_audit receipt
        where receipt.user_id = ${userId} and receipt.step = ${personLinkAudit.step}
          and ((receipt.state = 'dismissed:' || ${personLinkAudit.state}
                and (receipt.session_hash is null or receipt.session_hash = ${digest}))
            or (receipt.state = 'ended' and ${personLinkAudit.state} = 'linked'))
      )`,
    )).orderBy(desc(personLinkAudit.at), desc(personLinkAudit.event)).limit(1);
  return notice ?? null;
}

export function dismissNotice(db: Db, person: Person, event: string) {
  const userId = person.account.id;
  return db.transaction(async tx => {
    const [notice] = await tx.select().from(personLinkAudit).where(and(
      eq(personLinkAudit.userId, userId), eq(personLinkAudit.event, event),
      inArray(personLinkAudit.state, ["linked", "ended"]),
    )).for("update");
    if (!notice?.step) return false;
    // The session which made the change cannot acknowledge it on behalf
    // of other sessions. Any independent sign-in can close it for the login.
    const state = "dismissed:" + notice.state;
    const digest = noticeSession(person.id);
    const local = notice.sessionHash === digest;
    const [dismissed] = await tx.select({ event: personLinkAudit.event }).from(personLinkAudit).where(and(
      eq(personLinkAudit.userId, userId), eq(personLinkAudit.step, notice.step), eq(personLinkAudit.state, state),
      local ? undefined : sql`${personLinkAudit.sessionHash} is null`,
    )).limit(1);
    if (!dismissed) {
      await tx.insert(personLinkAudit).values({ step: notice.step, id: notice.id, userId, actor: "person", state,
        sessionHash: local ? digest : null });
      await trimAudit(tx as unknown as Db, userId);
    }
    return true;
  });
}

function due(row: Row, state: PersonLinkState, fields: Change) {
  const pending = fields.pending === undefined ? row.pending : fields.pending;
  if (pending) return new Date();
  if (state === "failed" || state === "ended") return new Date(Date.now() + day);
  if (state === "linked") return row.deadline;
  if (open.includes(state)) return row.deadline;
  return new Date(Date.now() + 10_000);
}

async function change(tx: Db, row: Row, state: PersonLinkState, actor: By, fields: Change = {}, pressedBy?: string) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.personLinks);
  const [next] = await tx.update(links).set({ ...fields, state, dueAt: due(row, state, fields), updatedAt: new Date() })
    .where(and(eq(links.step, row.step), eq(links.state, row.state))).returning();
  if (!next) throw Error("Step changed");
  // An acknowledgement completes delivery; it is not a second Unlink.
  if (row.state === "ended" && state === "ended") return next;
  return audit(tx, next, actor, state === "linked" ? row.sessionId ?? undefined : pressedBy);
}

async function fail(tx: Db, row: Row, reason: string) {
  return change(tx, row, "failed", "system", { ...privateGone, otherId: null, pending: null, reason });
}

async function end(tx: Db, row: Row, actor: "person" | "peer", pressedBy?: string) {
  await endPersonCompanyLinks(tx, row);
  return change(tx, row, "ended", actor, { ...privateGone, pending: actor === "person" ? "unlink" : null }, pressedBy);
}

export function view(row: Row) {
  return {
    id: row.id, peer: row.peer, reason: row.reason,
    canUnlink: row.state === "linked" || expired(row), deadline: row.deadline,
    state: active.includes(row.state) && row.state !== "linked" ? "waiting" : row.state,
    other: row.otherId && { id: row.otherId, name: row.otherName, email: row.otherEmail },
    companies: row.selection.map(({ local, remote, reason, linkId }) => ({ local, remote, reason, linkId })),
  };
}

function wire(row: Row): z.infer<typeof outcome> {
  if (!row.id) throw Error("Missing link ID");
  const state = open.includes(row.state) ? "open" : row.state;
  return outcome.parse({ id: row.id, state });
}

async function occupied(db: Db, userId: string, peer: string, otherId: string) {
  const [row] = await db.select().from(links).where(and(eq(links.peer, peer), inArray(links.state, active),
    or(eq(links.userId, userId), eq(links.otherId, otherId)))).limit(1);
  return !!row;
}

export function myCompanies(db: Db, userId: string) {
  return db.select({ id: companyTable.id, name: companyTable.name, prefix: companyTable.issuePrefix }).from(companyTable)
    .innerJoin(companyMemberships, eq(companyMemberships.companyId, companyTable.id))
    .where(and(eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userId),
      eq(companyMemberships.status, "active"))).orderBy(asc(companyTable.name), asc(companyTable.id));
}

export async function begin(db: Db, person: Person, peer: string, cookie: string, round?: string, companies: string[] = [], firstDeadline?: string) {
  const start = !round;
  const mine = new Set((await myCompanies(db, person.account.id)).map(c => c.id));
  if (companies.some(id => !mine.has(id)) || new Set(companies).size !== companies.length) return null;
  // A visit can only shorten its own window. The earlier server independently
  // enforces the original deadline, even if a browser alters the fragment.
  const deadline = new Date(Math.min(Date.now() + windowMs, firstDeadline ? Date.parse(firstDeadline) : Infinity));
  if (!(deadline.getTime() > Date.now())) return null;
  if (!await on(db)) return null;
  // Reserve before making any request, under the login lock. Failed contacts
  // and refused addresses count too. Neither waiting for the network nor
  // serializing replies holds the lock.
  const row = await db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const user = person.account.id;
    await tx.select({ id: authUsers.id }).from(authUsers).where(eq(authUsers.id, user)).for("no key update");
    // An Unlink that the other server has not answered counts too. It is tried without an end, so its number needs one.
    const [full] = await tx.select({ id: links.step }).from(links).where(and(eq(links.userId, user),
      or(inArray(links.state, [...open, "waiting", "decided", "confirmed"]), eq(links.pending, "unlink")))).offset(19).limit(1);
    const hour = new Date(Date.now() - 3_600_000);
    const [starts] = await tx.select({ n: count() }).from(links).where(and(eq(links.userId, user), gt(links.createdAt, hour)));
    const [refusals] = await tx.select({ n: count() }).from(personLinkAudit).where(and(eq(personLinkAudit.userId, user),
      gt(personLinkAudit.at, hour), eq(personLinkAudit.state, "refused")));
    if (starts!.n + refusals!.n >= 60) return null;
    if (!approved(db, peer)) {
      await tx.insert(personLinkAudit).values({ userId: user, actor: "person", state: "refused" });
      await trimAudit(tx, user);
      return null;
    }
    const [linked] = await tx.select({ id: links.id }).from(links).where(and(eq(links.userId, user),
      eq(links.peer, peer), inArray(links.state, active))).limit(1);
    if (full || linked) return null;
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.personLinks);
    const [created] = await tx.insert(links).values({
      round: round ?? randomUUID(), id: start ? null : randomUUID(), deadline, dueAt: deadline, deciding: start,
      peer, userId: user, sessionId: person.id, cookieHash: sha256Hex(cookie),
      state: start ? "started" : "visiting", companies,
    }).returning();
    return audit(tx, created!, "person");
  });
  if (!row) return null;
  const check = await send(db, peer, { kind: "approval" });
  if (!z.strictObject({ approved: z.literal(true) }).safeParse(check).success) {
    await db.transaction(raw => fail(raw as unknown as Db, row, "Could not establish this link"));
    return null;
  }
  return row;
}

function owns(row: Row | undefined, person: Person, cookie: string) {
  return !!row && row.userId === person.account.id && row.sessionId === person.id
    && row.cookieHash === sha256Hex(cookie) && !expired(row);
}

export async function bind(db: Db, person: Person, cookie: string, round: string, id: string, challenge: string) {
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [row] = await tx.select().from(links).where(and(eq(links.round, round), eq(links.userId, person.account.id),
      eq(links.state, "started"))).for("update");
    if (!row || !owns(row, person, cookie) || !approved(db, row.peer) || !await on(db)) return null;
    const code = token();
    await change(tx, row, "bound", "person", { id, challenge, codeHash: sha256Hex(code) });
    return { code, peer: row.peer, companies: row.companies, deadline: row.deadline };
  });
}

export async function preview(db: Db, person: Person, cookie: string, id: string, code: string) {
  const [row] = await db.select().from(links).where(and(eq(links.id, id), eq(links.state, "visiting")));
  if (!row?.round || !owns(row, person, cookie) || !await on(db)) return null;
  const result = await send(db, row.peer, { kind: "read", id, round: row.round, code, cookie });
  const parsed = z.strictObject({ account: login, pressed: z.literal(true) }).safeParse(result);
  if (!parsed.success || expired(row)) {
    await db.transaction(raw => fail(raw as unknown as Db, row, "Browser check failed"));
    return null;
  }
  const other = parsed.data.account;
  await db.transaction(raw => change(raw as unknown as Db, row, "preview", "person", {
    otherId: other.id, otherName: other.name, otherEmail: other.email,
  }));
  return { account: person.account, other, peer: row.peer };
}

export async function confirm(db: Db, person: Person, cookie: string, id: string, other: string, selection: PersonLinkSelection[]) {
  const row = await db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [step] = await tx.select().from(links).where(and(eq(links.id, id), eq(links.userId, person.account.id))).for("update");
    if (!step || step.deciding || step.otherId !== other) return null;
    if (active.includes(step.state)) {
      if (!owns(step, person, cookie)) return null;
      return step;
    }
    if (step.state !== "preview" || expired(step) || step.cookieHash !== sha256Hex(cookie)
      || !approved(db, step.peer) || !await on(db)) return null;
    if (step.sessionId !== person.id) {
      // An old login may sign in again on this server, under this exact
      // account. Never transfer a visit to another live or pre-existing login.
      const original = await session(tx, step.userId, step.sessionId);
      if (!original || original.createdAt.getTime() > Date.now() - windowMs
        || person.createdAt < step.createdAt) return null;
    }
    if (await occupied(tx, step.userId, step.peer, other)) return fail(tx, step, "Already linked");
    const mine = new Set((await myCompanies(tx, person.account.id)).map(c => c.id));
    if (selection.some(c => !mine.has(c.local)) || new Set(selection.map(c => c.local + c.remote)).size !== selection.length) return null;
    return change(tx, step, "waiting", "person", { ...proofGone, sessionId: person.id, selection });
  });
  if (!row) return null;
  if (row.state === "failed") {
    await send(db, row.peer, { kind: "cancel", id });
    return view(row);
  }
  return view(await reconcile(db, row));
}

// Ended steps are cleared after a day. If the answer to an Unlink was lost before that, the other server asks again, for
// good if it only gets refusals. So it is told "ended", in the same words whether the step has ended, was never there or
// belongs to another server. Only an open link with this ID for the asking server gets no such answer.
async function nothingToEnd(tx: Db, peer: string, id: string) {
  const [half] = await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks)
    .where(and(eq(primaryAgentLinks.id, id), eq(primaryAgentLinks.peerServer, peer), isNull(primaryAgentLinks.endedReason))).limit(1);
  if (half) return null;
  const theirs = () => tx.select({ step: links.step }).from(links).where(eq(links.id, id));
  if ((await theirs()).length) {
    // One entry for each asking server and link, however often it asks. It names no person: with the owner's ID, "ended"
    // would tell him that his link is over, and "refused" would count toward his starts.
    const entry = { id, peerHash: sha256Hex(peer), actor: "peer", state: "foreign_unlink" };
    const noted = async () => (await tx.select({ event: personLinkAudit.event }).from(personLinkAudit).where(and(isNull(personLinkAudit.userId),
      eq(personLinkAudit.id, id), eq(personLinkAudit.peerHash, entry.peerHash), eq(personLinkAudit.state, entry.state))).limit(1)).length > 0;
    if (!await noted()) {
      await theirs().for("update");
      if (!await noted()) await tx.insert(personLinkAudit).values(entry);
    }
  }
  return { id, state: "ended" };
}

export async function receive(db: Db, peer: string, request: LinkCall) {
  if (!approved(db, peer)) return null;
  if (request.kind === "approval") return { approved: await on(db), ...(request.next && { accepted: request.next.kid }) };
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [row] = await tx.select().from(links).where(and(eq(links.id, request.id), eq(links.peer, peer))).for("update");
    if (!row) return request.kind === "unlink" ? nothingToEnd(tx, peer, request.id) : null;
    if (request.kind === "read") {
      if (!row.deciding || row.state !== "bound" || expired(row) || row.round !== request.round
        || sha256Hex(request.code) !== row.codeHash || sha256Hex(request.cookie) !== row.challenge || !await on(db)) return null;
      const current = await session(tx, row.userId, row.sessionId);
      if (!current) return null;
      await change(tx, row, "preview", "peer", proofGone);
      return { account: current.account, pressed: true };
    }
    if (request.kind === "finish") {
      if (!row.deciding || row.userId !== request.other) return null;
      if (row.state !== "preview") return row.otherId && row.otherId !== request.account.id ? null : wire(row);
      if (expired(row) || !await session(tx, row.userId, row.sessionId) || !await on(db)
        || request.companies.some(c => !row.companies.includes(c.remote)) || await occupied(tx, row.userId, peer, request.account.id)) {
        return wire(await fail(tx, row, "Not linked"));
      }
      return wire(await change(tx, row, "decided", "peer", {
        ...closed, selection: request.companies.map(({ local, remote }) => ({ local: remote, remote: local })),
        otherId: request.account.id, otherName: request.account.name, otherEmail: request.account.email,
      }));
    }
    if (request.kind === "cancel") {
      if (open.includes(row.state)) await fail(tx, row, "Cancelled");
      else if (row.state === "waiting" && !row.pending) await change(tx, row, "waiting", "peer", { pending: "cancel" });
      return { id: row.id, received: true };
    }
    if (request.kind === "unlink") {
      if (open.includes(row.state)) {
        await fail(tx, row, "Cancelled");
        return { id: row.id, state: "ended" };
      }
      if (row.state === "failed") return { id: row.id, state: "ended" };
      if (active.includes(row.state)) return wire(await end(tx, row, "peer"));
      return row.state === "ended" ? wire(row) : null;
    }
    if (open.includes(row.state) && expired(row)) return wire(await fail(tx, row, "Expired"));
    // The deciding side records the decision before replying. Only after the
    // other side has recorded it as well can either report a usable link.
    if (row.deciding && row.state === "decided" && ["confirmed", "linked"].includes(request.state)) {
      return wire(await change(tx, row, "linked", "peer"));
    }
    if (!row.deciding && row.state === "waiting" && ["decided", "linked"].includes(request.state)) {
      return wire(await change(tx, row, "confirmed", "peer", { ...closed, pending: null }));
    }
    if (!row.deciding && row.state === "confirmed" && request.state === "linked") {
      return wire(await change(tx, row, "linked", "peer"));
    }
    return wire(row);
  });
}

// No transaction holds a lock across an HTTP request. Re-read under lock
// before applying the answer: an intervening personal Unlink always wins.
async function ask(db: Db, row: Row, request: LinkCall) {
  const answer = outcome.safeParse(await send(db, row.peer, request));
  if (!answer.success || answer.data.id !== row.id) return row;
  const remote = answer.data.state;
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [now] = await tx.select().from(links).where(eq(links.step, row.step)).for("update");
    if (!now || now.state !== row.state) return now ?? row;
    if (now.state === "ended" && remote === "ended") return change(tx, now, "ended", "system", { pending: null });
    if (active.includes(now.state) && remote === "ended") return end(tx, now, "peer");
    if (now.state === "waiting") {
      if (remote === "failed") return fail(tx, now, "Not linked");
      if (remote === "decided" || remote === "linked") {
        return change(tx, now, "confirmed", "system", { ...closed, pending: null });
      }
    }
    if ((now.state === "decided" && remote === "confirmed") ||
        (["decided", "confirmed"].includes(now.state) && remote === "linked")) {
      return change(tx, now, "linked", "system");
    }
    return now;
  });
}

export async function reconcile(db: Db, row: Row): Promise<Row> {
  const id = row.id;
  if (!id) return row;
  if (row.state === "failed" && row.pending === "cancel" && expired(row)) {
    return db.transaction(raw => change(raw as unknown as Db, row, "failed", "system", { pending: null }));
  }
  if (!approved(db, row.peer)) return row;
  if (row.pending === "unlink") return ask(db, row, { kind: "unlink", id });
  if (row.pending === "cancel") {
    const result = await send(db, row.peer, { kind: "cancel", id });
    if (row.state === "failed" && (expired(row) || z.strictObject({ id: z.literal(id), received: z.literal(true) }).safeParse(result).success)) {
      return db.transaction(raw => change(raw as unknown as Db, row, "failed", "system", { pending: null }));
    }
  }
  if (row.state === "waiting" && !row.pending && !expired(row) && await on(db)) {
    const person = await session(db, row.userId, row.sessionId);
    if (person && row.otherId) {
      row = await ask(db, row, { kind: "finish", id, account: person.account, other: row.otherId, companies: row.selection.map(({ local, remote }) => ({ local, remote })) });
    }
  }
  if (["waiting", "confirmed", "decided"].includes(row.state)) {
    row = await ask(db, row, { kind: "status", ...wire(row) });
  }
  return row;
}

export async function stop(db: Db, person: Person, id: string, unlink: boolean) {
  const row = await db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [prev] = await tx.select().from(links).where(and(eq(links.id, id), eq(links.userId, person.account.id))).for("update");
    if (!prev) return null;
    if (unlink) return active.includes(prev.state) ? end(tx, prev, "person", person.id) : null;
    if (open.includes(prev.state)) {
      return change(tx, prev, "failed", "person", { ...privateGone, otherId: null, pending: "cancel", reason: "Cancelled" });
    }
    if (prev.state === "waiting" && !prev.pending) return change(tx, prev, prev.state, "person", { pending: "cancel" });
    return prev;
  });
  return row && view(row);
}

// Unlink remains durable even if the operator removes the peer for weeks.
// Before expiry a prompt reconciliation can still finish the round. After
// expiry, time spent waiting counts from the immutable deadline, not from a
// recovery attempt or a later Cancel. Unlink starts its own clock.
function retryDelay(row: Row, now: number) {
  const unlink = row.pending === "unlink";
  if (!unlink && (!["waiting", "decided", "confirmed"].includes(row.state) || row.deadline.getTime() > now)) return 5_000;
  let elapsed = now - (unlink ? row.updatedAt : row.deadline).getTime();
  for (const delay of PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS) {
    if (elapsed < delay) return delay;
    elapsed -= delay;
  }
  return PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS.at(-1)!;
}

// Only unfinished work has a deadline. A durable lease lets a crashed
// dispatcher resume without a new browser visit. Never wait on HTTP inside
// a transaction or make a page read run the delivery queue.
export function personLinkDelivery(db: Db) {
  let next: number | null = null;
  return {
    retryMs: 5_000,
    async run(signal: AbortSignal) {
      const rows = await db.select().from(links).where(lte(links.dueAt, new Date())).orderBy(asc(links.dueAt)).limit(32);
      // Launch the bounded batch together so an unreachable peer never
      // serializes delivery to healthy peers. No transaction spans a call.
      const results = await Promise.allSettled(rows.map(async row => {
        if (signal.aborted) return;
        const now = Date.now();
        const [leased] = await db.update(links).set({ dueAt: new Date(now + retryDelay(row, now)) })
          .where(and(eq(links.step, row.step), eq(links.state, row.state), lte(links.dueAt, new Date())))
          .returning();
        if (!leased) return;
        if (leased.state === "linked") {
          await db.update(links).set({ ...credentialsGone, dueAt: null })
            .where(and(eq(links.step, leased.step), eq(links.state, "linked")));
        } else if (open.includes(leased.state)) {
          if (expired(leased)) await db.transaction(raw => fail(raw as unknown as Db, leased, "Expired"));
        } else if (!leased.pending && ["failed", "ended"].includes(leased.state)) {
          await db.delete(links).where(and(eq(links.step, leased.step), eq(links.state, leased.state),
            lte(links.updatedAt, new Date(Date.now() - day))));
        } else {
          await reconcile(db, leased);
        }
      }));
      if (results.some(result => result.status === "rejected")) throw Error("Account link delivery incomplete");
    },
    async hasPending() {
      const [first] = await db.select({ due: links.dueAt }).from(links)
        .where(sql`${links.dueAt} is not null`).orderBy(asc(links.dueAt)).limit(1);
      next = first?.due?.getTime() ?? null;
      return false;
    },
    nextRunAt: () => next,
  };
}

export async function legacyLinks(db: Db, userId: string, memberships: { id: string }[]) {
  const result = [];
  for (const company of [...memberships].sort((a, b) => a.id.localeCompare(b.id))) {
    const rows = await db.select({
      id: primaryAgentLinks.id, companyId: primaryAgentLinks.companyId, company: companyTable.name,
      peer: primaryAgentLinks.peerServer, remote: primaryAgentLinks.peerCompanyId,
      stopped: primaryAgentLinks.personStoppedAt,
    }).from(primaryAgentLinks).innerJoin(companyTable, eq(companyTable.id, primaryAgentLinks.companyId))
      .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, companyTable.id),
        eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userId),
        eq(companyMemberships.status, "active")))
      .where(and(eq(primaryAgentLinks.companyId, company.id), attachedHalf,
        eq(primaryAgentLinks.userId, userId), eq(primaryAgentLinks.madeByKind, "person"),
        sql`not exists (select 1 from person_links p where p.user_id = ${userId} and p.state = 'linked'
          and exists (select 1 from jsonb_array_elements(p.selection) c where c->>'linkId' = ${primaryAgentLinks.id}::text))`))
      .orderBy(primaryAgentLinks.id);
    result.push(...rows.filter(row => approved(db, row.peer)));
  }
  return result;
}

export async function notices(db: Db, person: Person) {
  const rows = await db.select().from(links).where(and(eq(links.userId, person.account.id), inArray(links.state, active)));
  const changed = await db.select({ peer: personLinkPins.peer }).from(personLinkPins)
    .where(sql`${personLinkPins.changedAt} is not null`);
  // Only the browser takes the codes for the companies from one server to the other. So a linked account says for each
  // company whether that link stands too: the half is here, hasn't ended, and the other server has its half as well. The ID
  // kept with the selection doesn't show that, because a half whose answer never came is taken away again.
  const chosen = rows.flatMap(row => row.selection.map(c => c.local));
  const halves = !chosen.length ? [] : await db.select({
    local: primaryAgentLinks.companyId, peer: primaryAgentLinks.peerServer, remote: primaryAgentLinks.peerCompanyId, other: primaryAgentLinks.peerUserId,
    claim: primaryAgentLinks.accountLinkId,
    // The other half has spoken since this one was made. What it said before an Unlink is about the earlier link.
    heard: sql<boolean>`${primaryAgentLinks.peerGeneration} is not null or coalesce(${primaryAgentLinks.lastConfirmedAt} > ${primaryAgentLinks.madeAt}, false)`,
  }).from(primaryAgentLinks).where(and(inArray(primaryAgentLinks.companyId, chosen), eq(primaryAgentLinks.userId, person.account.id),
    isNull(primaryAgentLinks.endedReason)));
  const shown = (row: Row) => ({
    ...view(row),
    // The sign-in that took part can still bring them together while the round lasts (companyPress checks it again).
    canFinish: row.state === "linked" && !expired(row) && row.sessionId === person.id,
    // A half that stands on the other server's code was made after that server had accepted it. One that stands on a code
    // from here doesn't show that the answer arrived over there, so the other half has to have spoken.
    companies: row.selection.map(({ local, remote, claimId }) => ({ local, remote,
      linked: halves.some(h => h.local === local && h.remote === remote && h.peer === row.peer && h.other === row.otherId
        && (h.heard || (h.claim !== null && h.claim !== claimId))) })),
  });
  return rows.map(row => !approved(db, row.peer) ? { id: row.id, state: "unavailable" }
    : changed.some(p => p.peer === row.peer) ? { ...shown(row), state: "key_changed" } : shown(row));
}
