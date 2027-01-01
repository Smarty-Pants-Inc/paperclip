import { AsyncLocalStorage } from "node:async_hooks";
import type { RequestHandler } from "express";
import { and, eq } from "drizzle-orm";
import { companyMemberships, type Db } from "@paperclipai/db";
import { forbidden } from "../errors.js";
import type { AuthorizationActor } from "./authorization.js";
import { agentUsesOwnersRights, OWNERS_AGENT_HINT } from "./owner-agent-rights.js";

/**
 * With PAPERCLIP_OWNER_ONLY_SHARED_CONTENT=true, only an owner of a company changes what every agent of that company
 * gets: its skills, the connections it shares with everybody, and the opening text for new agents.
 *
 * The check stands where the rows are written (shared-content-write-guard.ts). This module says who is writing. There are
 * three answers: a request (a person or an agent), the server's own upkeep under one of the names below, or nobody known.
 * Only an owner and named upkeep may change shared content.
 */
export const ownerOnlySharedContentEnabled = () => process.env.PAPERCLIP_OWNER_ONLY_SHARED_CONTENT === "true";

export const OWNER_ONLY_SHARED_CONTENT = "owner_only_shared_content";

/** Every kind of the server's own work that writes shared content. What it writes never comes from a caller's request. */
export type ServerUpkeep =
  | "shipped skills"
  | "linked skill folders"
  | "skill repositories"
  | "skill packages"
  | "plugin skills"
  | "plugin connections"
  | "startup repairs"
  | "a person leaves"
  | "company deletion"
  | "access that a card grants"
  | "paid credits off"
  | ServerReport;

/**
 * Upkeep that anybody can set off, by a click, a tool call or a message. Its name covers only what the service or the
 * server itself reports. It never covers who may do what: that stays with an owner, whoever pressed the button.
 */
export type ServerReport = "connection health" | "sign-in renewal" | "action lists" | "chat channels" | "GitHub access";
const REPORTS: ReadonlySet<string> = new Set<ServerReport>(["connection health", "sign-in renewal", "action lists", "chat channels", "GitHub access"]);

/** `afterwards`: work that the request began and that ends after its answer. */
type RequestCaller = { kind: "request"; actor: () => AuthorizationActor | undefined; active: boolean; owns: Map<string, Promise<boolean>>; afterwards?: true };
type UpkeepCaller = { kind: "upkeep"; name: ServerUpkeep; active: boolean; within: SharedContentCaller | undefined };
export type SharedContentCaller = RequestCaller | UpkeepCaller;

const callers = new AsyncLocalStorage<SharedContentCaller>();

/** Who writes now. Work that outlives its request or its upkeep keeps the async context, but not the caller. */
export function sharedContentCaller(): SharedContentCaller | null {
  const caller = callers.getStore();
  return caller?.active ? caller : null;
}

async function during<T>(caller: SharedContentCaller, work: () => T | PromiseLike<T>): Promise<T> {
  try {
    // Awaited inside: a query runs when it is awaited, not when it is built.
    return await callers.run(caller, async () => await work());
  } finally {
    caller.active = false;
  }
}

/** The server's own work, by name. Wrap only what the server itself decides, never what a caller sent. */
export function asServerUpkeep<T>(name: ServerUpkeep, work: () => T | PromiseLike<T>): Promise<T> {
  if (!ownerOnlySharedContentEnabled()) return work() as Promise<T>;
  return during({ kind: "upkeep", name, active: true, within: callers.getStore() }, work);
}

/** Work of a request that goes on after its answer, or that lost the request's context on the way. */
export function asSharedContentCaller<T>(actor: AuthorizationActor, work: () => T | PromiseLike<T>): Promise<T> {
  if (!ownerOnlySharedContentEnabled()) return work() as Promise<T>;
  return during({ kind: "request", actor: () => actor, active: true, owns: new Map() }, work);
}

/**
 * Some work saves only after the answer, when a person has done their part elsewhere: a sign-in with a browser code. Ask for
 * this while the request runs. What it returns then saves for the same person or agent, and asks for their rights again.
 */
export function rememberSharedContentCaller(): <T>(work: () => T | PromiseLike<T>) => Promise<T> {
  const actor = ownerOnlySharedContentEnabled() ? startedBy()?.actor() : undefined;
  if (!actor) return async work => await work();
  return work => during({ kind: "request", actor: () => actor, active: true, owns: new Map(), afterwards: true }, work);
}

/** Mount after the actor middleware. */
export const sharedContentRequestCaller: RequestHandler = (req, res, next) => {
  if (!ownerOnlySharedContentEnabled()) return next();
  const caller: SharedContentCaller = { kind: "request", actor: () => req.actor, active: true, owns: new Map() };
  // After the answer, or once the client has left, what still runs is nobody's request any more.
  for (const end of ["finish", "close"]) res.once(end, () => { caller.active = false; });
  callers.run(caller, next);
};

export async function isCompanyOwner(db: Pick<Db, "select">, companyId: string, userId: string | null | undefined): Promise<boolean> {
  if (!userId) return false;
  const [owner] = await db.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active"),
    eq(companyMemberships.membershipRole, "owner"))).limit(1);
  return Boolean(owner);
}

/** The app: a signed-in person's own session, never a saved key or a tool that acts for them. */
const APP_SOURCES = new Set(["session", "cloud_tenant", "local_implicit"]);

/** The owner in the app, or an agent that acts for the owner (owner-agent-rights.ts). Nobody else. */
async function usesOwnersRights(db: Pick<Db, "select">, companyId: string, actor: AuthorizationActor | undefined, afterwards?: true): Promise<boolean> {
  if (actor?.type === "board") return APP_SOURCES.has(actor.source ?? "") && isCompanyOwner(db, companyId, actor.userId);
  return actor?.type === "agent" && await isCompanyOwner(db, companyId, actor.onBehalfOfUserId) && agentUsesOwnersRights(db, companyId, actor, afterwards);
}

/** Does this request act with an owner's rights in this company? Asked once per request and company. */
function ownsCompany(db: Pick<Db, "select">, companyId: string, caller: RequestCaller): Promise<boolean> {
  let answer = caller.owns.get(companyId);
  if (!answer) {
    answer = usesOwnersRights(db, companyId, caller.actor(), caller.afterwards);
    caller.owns.set(companyId, answer);
    // Only a yes is kept: whoever makes a company becomes its owner within the same request.
    const forget = () => { caller.owns.delete(companyId); };
    answer.then(yes => { if (!yes) forget(); }, forget);
  }
  return answer;
}

/** Nobody else has anything in a company that this request has just made: it may fill it. */
export function madeCompany(companyId: string): void {
  startedBy()?.owns.set(companyId, Promise.resolve(true));
}

/** The request that this work belongs to, also when it is upkeep that the request set off. Null once the request is over. */
function startedBy(): RequestCaller | null {
  let caller: SharedContentCaller | undefined = callers.getStore();
  while (caller?.kind === "upkeep") caller = caller.within;
  return caller?.active ? caller : null;
}

/** Is this work covered by upkeep that only reports? */
export const onlyReports = () => { const caller = sharedContentCaller(); return caller?.kind === "upkeep" && REPORTS.has(caller.name); };

/** May this caller change what the whole company gets: an owner, or upkeep that does more than report? */
export async function mayChangeSharedContent(db: Pick<Db, "select">, companyId: string): Promise<boolean> {
  if (!ownerOnlySharedContentEnabled()) return true;
  let caller: SharedContentCaller | undefined = callers.getStore();
  while (caller?.active && caller.kind === "upkeep") {
    if (!REPORTS.has(caller.name)) return true;
    caller = caller.within;
  }
  return caller?.active && caller.kind === "request" ? ownsCompany(db, companyId, caller) : false;
}

/** For upkeep that shares something with everybody: has the server begun it, or an owner? */
export async function begunByServerOrOwner(db: Pick<Db, "select">, companyId: string): Promise<boolean> {
  const request = ownerOnlySharedContentEnabled() ? startedBy() : null;
  return !request || ownsCompany(db, companyId, request);
}

export function sharedContentRefusal(what: string) {
  return forbidden(`Only a company owner can change ${what}. The owner can do it in the app, or ${OWNERS_AGENT_HINT}.`,
    { code: OWNER_ONLY_SHARED_CONTENT });
}

/**
 * A connection that nobody assigned reaches the whole company. One that is made by somebody who may not share it starts
 * with nobody instead, as if they had chosen that.
 */
export async function withStartingAccess(db: Pick<Db, "select">, companyId: string, config: Record<string, unknown>): Promise<Record<string, unknown>> {
  return await mayChangeSharedContent(db, companyId) ? config : { ...config, agentAccessConfigured: true };
}

/** New settings for a connection keep the choice of who gets it, whoever sends them. Without the setting, as before. */
export function withKeptAccess(saved: Record<string, unknown>, config: Record<string, unknown>): Record<string, unknown> {
  if (!ownerOnlySharedContentEnabled()) return config;
  const kept = (["agentAccessConfigured", "mcpAgentAccessConfigured"] as const).filter(marker => saved[marker] === true && config[marker] !== true);
  return kept.length ? { ...config, ...Object.fromEntries(kept.map(marker => [marker, true])) } : config;
}

/** An import or update of a skill repository runs for the person who set it up. Only an owner's changes the library. */
export async function assertSkillSourceSetUpByOwner(db: Pick<Db, "select">, companyId: string, userId: string | null) {
  if (!ownerOnlySharedContentEnabled() || await isCompanyOwner(db, companyId, userId)) return;
  throw forbidden("Only a repository that a company owner set up updates the company's skills. An owner can set it up again under Skills.",
    { code: OWNER_ONLY_SHARED_CONTENT });
}
