import { AsyncLocalStorage } from "node:async_hooks";
import type { NextFunction, Request, Response } from "express";

/**
 * What the authenticated actor of the current request is, as the server derived it. It is set only by the
 * middleware below (and by tests), never from a request body, so the writers deep in a service can ask it:
 * - `personUserId`: the signed-in person behind the request (a session, the cloud tenant's header sign-in or the
 *   local board). A board API key, an OAuth tool grant, an agent run and a background job have none, so a hire
 *   they make never becomes anyone's primary agent.
 * - `instanceAdmin`: the actor is an instance admin (or the local board), who may rename a primary agent.
 */
export type RequestAttribution = { personUserId: string | null; instanceAdmin: boolean; nameAuthorized?: boolean };

const store = new AsyncLocalStorage<RequestAttribution>();
const SIGNED_IN_SOURCES = new Set(["session", "cloud_tenant", "local_implicit"]);

/**
 * May a hire made now by `createdByUserId` become that person's primary agent? Inside an HTTP request: only when the
 * request's own actor is that signed-in person (never a board key, an OAuth grant or an agent). Outside any request
 * (a direct service call, a script) there is no actor to doubt and nothing to attribute: the caller decides.
 */
export function hireMaySetPrimary(createdByUserId: string): boolean {
  const attribution = store.getStore();
  return !attribution || attribution.personUserId === createdByUserId;
}

export function currentActorIsInstanceAdmin(): boolean {
  return store.getStore()?.instanceAdmin === true;
}

/**
 * May the current write rename a live primary agent? An instance admin may. So may a server flow that has itself
 * verified the right to name the agent (see `runWithNameAuthority`).
 */
export function currentNameAuthority(): boolean {
  const attribution = store.getStore();
  return attribution?.instanceAdmin === true || attribution?.nameAuthorized === true;
}

/** Run one write with a rename authority the caller has just verified on the server (never from a request body). */
export function runWithNameAuthority<T>(work: () => T): T {
  return store.run({ ...(store.getStore() ?? { personUserId: null, instanceAdmin: false }), nameAuthorized: true }, work);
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
    personUserId: board && actor.userId && actor.source && SIGNED_IN_SOURCES.has(actor.source) ? actor.userId : null,
    instanceAdmin: board && (actor.isInstanceAdmin === true || actor.source === "local_implicit"),
  };
}

/** Mount after the actor middleware. */
export function requestAttribution() {
  return (req: Request, _res: Response, next: NextFunction) => {
    store.run(attributionOf(req.actor), next);
  };
}
