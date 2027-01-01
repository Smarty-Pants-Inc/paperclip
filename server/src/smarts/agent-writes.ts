// How a whole text gets into a Smart, whichever way it came in: an agent's, a
// plugin's, or a person's from another program or from today's view.
//
// The documents' process puts it onto the page and keeps it as a finished
// version, in one transaction of its own (service/agent.ts). It runs in one
// server only, so another one asks it over the signed way between servers
// (services/peer-ipc.ts). Everything that can refuse the text is asked before
// that. Once the process has saved it there are only two answers left: "saved",
// and "not known, send it again".
//
// The process is asked in the middle of the server's own transaction, which
// holds a database connection meanwhile. So only a few such calls are under way
// at once; the others wait before they open theirs.
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import http from "node:http";
import { and, eq } from "drizzle-orm";
import { issueDocuments, smartDocuments, smartVersions, type Db } from "@paperclipai/db";
import { conflict, HttpError, payloadTooLarge } from "../errors.js";
import { broadcastToPeers, registerPeerTopicHandler, sendToPeer } from "../services/peer-ipc.js";
import { SECRET_HEADER } from "./messages.js";
import type { AgentText, Outcome } from "./service/agent.js";
import type { SmartsSupervisor } from "./supervisor.js";
import { smartsAreOn } from "./switch.js";

/** The whole way: to the other server, to the process, and back. */
const CALL_MS = 5_000;
/** A connection that broke is tried once more if there is at least this much left. */
const AGAIN_MS = 1_000;
const AT_ONCE = 3;
/** Whoever waits longer than this for their turn is told to come again. */
const IN_LINE_MS = 60_000;
const FIND_MS = 1_500;

const HERE = "smarts.here", TEXT = "smarts.agent-text";
/** The largest text Paperclip takes, as JSON: a letter takes at most 6 bytes there. */
const LARGE = { maxBodyBytes: 4 * 1024 * 1024 };
type Letter = { documentId: string; text: AgentText; leftMs: number };
type Where = "here" | { bootId: string };

const notSaved = (say: string, code: string, more: object = {}) => new HttpError(503, `${say} Your text wasn't saved.`, { code, saved: false, ...more });
/** It became a Smart a moment ago, after this call was begun. */
class JustOpened extends HttpError {}
export const justOpened = () => new JustOpened(503, "Somebody has just opened this document in the editor. Your text wasn't saved. Send your call again.", { code: "just-opened", saved: false });
const notKnown = () => new HttpError(503, "It isn't certain that your text was saved. Send exactly the same call again: it is never saved twice.", { code: "not-known", saved: null });

// ---- the process, in this server or in another ----

let own: SmartsSupervisor | null = null;
/** In the server that runs the process. Other servers' texts come in here too. */
export function agentTextsComeHere(smarts: SmartsSupervisor) {
  own = smarts;
  registerPeerTopicHandler(HERE, () => ({ here: smarts.state() === "ready" }));
  registerPeerTopicHandler<Letter, Outcome>(TEXT, ({ documentId, text, leftMs }) => askOwn(documentId, text, performance.now() + leftMs), LARGE);
}

function askOwn(documentId: string, text: AgentText, end: number): Promise<Outcome> {
  const to = own?.state() === "ready" ? own.address() : null;
  const leftMs = Math.floor(end - performance.now());
  if (!to || leftMs <= 0) return Promise.resolve({ saved: false, why: to ? "late" : "no-room" });
  return new Promise((resolve) => {
    const body = Buffer.from(JSON.stringify({ text, leftMs }), "utf8");
    let sent = false;
    // What the process doesn't answer in time it doesn't save any more, but it may have saved it already.
    const unknown = () => resolve(sent ? { saved: null } : { saved: false, why: "no-room" });
    const req = http.request({ host: "127.0.0.1", port: to.port, path: `/documents/${documentId}/text`, method: "POST", timeout: leftMs, headers: { [SECRET_HEADER]: to.secret, "content-type": "application/json", "content-length": body.length } }, (res) => {
      const parts: Buffer[] = [];
      res.on("data", (part: Buffer) => parts.push(part)).on("error", unknown).on("end", () => {
        try {
          if (res.statusCode === 200) return resolve(JSON.parse(Buffer.concat(parts).toString("utf8")) as Outcome);
        } catch {
          // told below
        }
        unknown();
      });
    });
    req.on("timeout", () => req.destroy()).on("error", unknown);
    // A connection that an earlier text has left open is used again: then it goes out at once.
    req.on("socket", (socket) => (socket.connecting ? socket.once("connect", () => (sent = true)) : (sent = true)));
    req.end(body);
  });
}

/** The server that said last that it runs the process. */
let last: Where | null = null;
async function find(db: Db): Promise<Where | null> {
  if (own?.state() === "ready") return "here";
  if (last && last !== "here") return last;
  // One that was killed may answer under its old entry and its new one: the first yes is enough.
  const { results } = await broadcastToPeers<{ here: boolean }>(db, HERE, {}, undefined, { timeoutMs: FIND_MS });
  const yes = results.find((r) => r.ok && r.result?.here === true);
  return (last = yes ? { bootId: yes.bootId } : null);
}

/** What the other server's refusal of a message says for certain: it never reached its process. */
const NEVER_TAKEN = new Set([400, 401, 403, 404, 413]);

async function ask(db: Db, where: Where, documentId: string, text: AgentText, end: number): Promise<Outcome> {
  /** It may have reached the process, and the answer was lost. */
  let taken = false;
  for (let first = true; ; first = false) {
    if (where === "here") return askOwn(documentId, text, end);
    const leftMs = Math.floor(end - performance.now());
    const got = await sendToPeer<Outcome>(db, where.bootId, TEXT, { documentId, text, leftMs } satisfies Letter, { timeoutMs: leftMs, large: LARGE });
    if (got.ok) return got.result ?? { saved: null };
    last = null; // it's looked for again
    if (got.reason === "payload_too_large") return { saved: false, why: "too-large" };
    // It was sent if there's an answer to it, or none came. Otherwise that server isn't there under this entry any more.
    if (got.status !== undefined ? !NEVER_TAKEN.has(got.status) : got.reason === "network_error" || got.reason === "timeout") taken = true;
    const again = first && end - performance.now() >= AGAIN_MS ? await find(db) : null;
    if (!again) return taken ? { saved: null } : { saved: false, why: "no-room" };
    where = again;
  }
}

// ---- one call's turn ----

type Turn = { documentId: string; where: Where | null };
const turns = new AsyncLocalStorage<Turn>();
let underWay = 0;
const inLine: (() => void)[] = [];
const done = () => {
  underWay -= 1;
  inLine.shift()?.();
};

async function myTurn() {
  if (underWay >= AT_ONCE) await new Promise<void>((resolve, reject) => {
    const go = () => (clearTimeout(patience), resolve());
    const patience = setTimeout(() => {
      inLine.splice(inLine.indexOf(go), 1);
      reject(notSaved("Too many agents are writing at once. Try again in a minute.", "busy"));
    }, IN_LINE_MS);
    inLine.push(go);
  });
  underWay += 1;
}

const isTransaction = (db: Db) => typeof (db as { rollback?: unknown }).rollback === "function";

/**
 * Runs `write`, which saves a whole text in this document. If that is a Smart, it waits for its turn first
 * and looks up where the process is, before `write` opens a transaction: call it before you open one of your own.
 */
export async function inSmartTurn<T>(db: Db, doc: { issueId: string; key: string }, write: () => Promise<T>): Promise<T> {
  if (turns.getStore()) return write();
  // It may become a Smart while this is under way. In somebody's own transaction they have to begin anew themselves.
  return inTurn(db, doc, write).catch((err) => {
    if (!(err instanceof JustOpened) || isTransaction(db)) throw err;
    return inTurn(db, doc, write);
  });
}

async function inTurn<T>(db: Db, doc: { issueId: string; key: string }, write: () => Promise<T>): Promise<T> {
  const [smart] = await db.select({ id: smartDocuments.documentId }).from(smartDocuments).innerJoin(issueDocuments, eq(issueDocuments.documentId, smartDocuments.documentId))
    .where(and(eq(issueDocuments.issueId, doc.issueId), eq(issueDocuments.key, doc.key.trim().toLowerCase())));
  if (!smart || !(await smartsAreOn(db))) return write();
  // In somebody's transaction already: nobody waits with a connection in hand.
  if (isTransaction(db) && underWay >= AT_ONCE) throw notSaved("Too many agents are writing at once. Try again in a minute.", "busy");
  await myTurn();
  try {
    return await turns.run({ documentId: smart.id, where: await find(db) }, write);
  } finally {
    done();
  }
}

/** Asks the process to save this text. Returns the id of its finished version, which the caller saves like any other write. */
export async function askForVersion(db: Db, documentId: string, text: AgentText): Promise<{ versionId: string } | { locked: true }> {
  const turn = turns.getStore();
  if (!turn || turn.documentId !== documentId) throw justOpened();
  if (!turn.where) throw notSaved("Smarts aren't ready just now, and this document is one. Try again in a minute.", "smarts-not-ready");
  const outcome = await ask(db, turn.where, documentId, text, performance.now() + CALL_MS);
  if (outcome.saved) return { versionId: outcome.versionId };
  if (outcome.saved === null) throw notKnown();
  switch (outcome.why) {
    case "locked": return { locked: true };
    case "gone": throw new HttpError(404, "Document not found");
    case "outdated":
    case "waiting": throw conflict("Document was updated by someone else", { code: "outdated", saved: false });
    case "changed":
    case "busy": throw conflict(outcome.say ?? "People are writing in the same lines. Your text wasn't saved. Read the document again, then decide.", { code: `line-${outcome.why}`, saved: false, line: outcome.line ?? null });
    case "too-large": throw payloadTooLarge("This document is open in the editor and would become too large for it. Your text wasn't saved. Save it under another key.", { code: "too-large", saved: false });
    case "being-locked": throw notSaved("Somebody is locking this document at this moment. Send your call again in a few seconds.", outcome.why);
    default: throw notSaved("Smarts are busy just now. Try again in a minute.", outcome.why);
  }
}

/** The same call gets the same number, so that its text is never there twice. */
export const callIdOf = (call: { documentId: string; agentId: string | null; userId: string | null; baseRevisionId: string; title: string; body: string }) =>
  createHash("sha256").update(JSON.stringify([call.agentId, call.userId, call.documentId, call.baseRevisionId, call.title, call.body])).digest("hex");

/** The version that this very call has made already: nothing can refuse it any more. */
export async function versionOfCall(db: Pick<Db, "select">, documentId: string, callId: string) {
  const [version] = await db.select({ id: smartVersions.id, revisionId: smartVersions.revisionId }).from(smartVersions).where(and(eq(smartVersions.documentId, documentId), eq(smartVersions.callId, callId)));
  return version ?? null;
}
