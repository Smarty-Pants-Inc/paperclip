import { AsyncLocalStorage } from "node:async_hooks";
import type { NextFunction, Request, Response } from "express";

/**
 * What the authenticated actor of the current request is, as the server derived it. It is set only by the
 * middleware below (and by tests), never from a request body, so the writers deep in a service can ask it:
 * - `personUserId`: the signed-in person behind the request (a session, the cloud tenant's header sign-in or the
 *   local board). A board API key, an OAuth tool grant, an agent run and a background job have none, so a hire
 *   they make never becomes anyone's primary agent.
 * - `instanceAdmin`: allows an import to rename primary agents, not a signed-in admin's ordinary requests.
 * - `nameAuthorizedFor`: a server-verified owner exception, including the implicit board in local trusted mode.
 */
export type RequestAttribution = { mcpUserId?: string; personUserId: string | null; instanceAdmin: boolean; nameAuthorizedFor?: string; importRename?: boolean };

const store = new AsyncLocalStorage<RequestAttribution>();
const SIGNED_IN_SOURCES = new Set(["session", "cloud_tenant", "local_implicit"]);

/**
 * May a hire made now by `createdByUserId` become that person's primary agent? Inside an HTTP request: only when the
 * request's own actor is that signed-in person (never a board key, an OAuth grant or an agent). Outside any request
 * (a direct service call, a script) there is no actor to doubt and nothing to attribute: the caller decides.
 */
export function hireMaySetPrimary(createdByUserId: string): boolean {
  return requestIsPerson(createdByUserId);
}

/**
 * May the current request act as this signed-in person? Inside an HTTP request only when the request's own actor is
 * that person (never a board API key, an OAuth grant or an agent). Outside any request there is no actor to doubt.
 */
export function requestIsPerson(userId: string): boolean {
  const attribution = store.getStore();
  return !attribution || attribution.personUserId === userId;
}

/**
 * What the current write may do about a primary agent's fixed name: an import run by an instance admin
 * (`runWithImportRenameAuthority`) may rename any; a server flow that has verified a person's right to name the agent
 * (`runWithNameAuthority`) and the implicit local board may rename only when no other active owner holds it.
 */
export function currentNameAuthority(): { anyPrimary: boolean; ownerUserId: string | null } {
  const attribution = store.getStore();
  return { anyPrimary: attribution?.importRename === true && attribution.instanceAdmin, ownerUserId: attribution?.nameAuthorizedFor ?? null };
}

/** Run an import's renames: an instance admin's import keeps the right to rename a primary agent. Anyone else's gets none. */
export function runWithImportRenameAuthority<T>(work: () => T): T {
  const attribution = store.getStore();
  return attribution?.instanceAdmin ? store.run({ ...attribution, importRename: true }, work) : work();
}

/** Run one write with a rename authority the caller has just verified on the server (never from a request body). */
export function runWithNameAuthority<T>(userId: string, work: () => T): T {
  return store.run({ ...(store.getStore() ?? { personUserId: null, instanceAdmin: false }), nameAuthorizedFor: userId }, work);
}

/** Run work whose hires never become anyone's automatic primary agent (a hire made by an approval decision). */
export function runWithoutAutomaticPrimary<T>(work: () => T): T {
  return store.run({ ...(store.getStore() ?? { personUserId: null, instanceAdmin: false }), personUserId: null }, work);
}

export function runWithAttribution<T>(attribution: RequestAttribution, work: () => T): T {
  return store.run(attribution, work);
}

export function attributionOf(actor: Express.Request["actor"] | undefined): RequestAttribution {
  const board = actor?.type === "board";
  return {
    ...(board && actor.source === "mcp_oauth" && actor.userId ? { mcpUserId: actor.userId } : {}),
    personUserId: board && actor.userId && actor.source && SIGNED_IN_SOURCES.has(actor.source) ? actor.userId : null,
    instanceAdmin: board && (actor.isInstanceAdmin === true || actor.source === "local_implicit"),
    nameAuthorizedFor: board && actor.source === "local_implicit" ? actor.userId : undefined,
  };
}

// A personal API key is not an assistant connection. Match the actual
// writer, not other work a request might dispatch for a different user.
export function writtenViaMcp(userId: string | null | undefined): boolean {
  return !!userId && store.getStore()?.mcpUserId === userId;
}

/** Mount after the actor middleware. */
export function requestAttribution() {
  return (req: Request, _res: Response, next: NextFunction) => {
    store.run(attributionOf(req.actor), next);
  };
}
