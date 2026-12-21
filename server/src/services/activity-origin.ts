import { AsyncLocalStorage } from "node:async_hooks";
import type { NextFunction, Request, Response } from "express";

/**
 * The details field that says how a person's (or an agent's) change reached this server: through one of their
 * API keys, through an assistant they connected, or another origin a caller runs its work under. Its names are
 * labels shown beside the actor, never authority: a key's name is what its owner typed, and an assistant's name is
 * the name the assistant registered for itself.
 */
export const ACTED_VIA_FIELD = "actedVia";

export type ActedVia =
  | { kind: "user_key"; keyId: string; keyName: string | null }
  | { kind: "assistant_grant"; grantId: string; clientId: string | null; clientName: string | null }
  | ({ kind: string } & Record<string, unknown>);

/**
 * Where the work running now came from: the one actor whose activity rows it stamps, and what they carry. Work the
 * request starts (a wake, a run, a timer) inherits this context, so a row is stamped only when its actor is this
 * actor; a row by another agent, a run or the system is left as it is.
 */
export type ActivityOrigin = {
  actorType: "user" | "agent";
  actorId: string;
  actedVia: ActedVia;
};

const storage = new AsyncLocalStorage<ActivityOrigin>();

export function runWithActivityOrigin<T>(origin: ActivityOrigin, fn: () => T): T {
  return storage.run(origin, fn);
}

/** What an activity row written now by this actor carries in `details.actedVia`; null when it is not the origin's actor. */
export function activityOriginFor(actor: { actorType: string; actorId: string }): ActedVia | null {
  const origin = storage.getStore();
  if (!origin || actor.actorType !== origin.actorType || actor.actorId !== origin.actorId) return null;
  return origin.actedVia;
}

/** Details as a caller supplied them, less any `actedVia`: only the verified request may set it. */
export function withoutActedVia<T extends Record<string, unknown> | null>(details: T): T {
  if (!details || !(ACTED_VIA_FIELD in details)) return details;
  const { [ACTED_VIA_FIELD]: _supplied, ...rest } = details;
  return rest as T;
}

/** The origin of a request's verified actor: a person's API key or a person's assistant connection; null otherwise. */
export function activityOriginOfActor(actor: Request["actor"] | undefined): ActivityOrigin | null {
  if (actor?.type !== "board" || !actor.userId) return null;
  if (actor.source === "board_key" && actor.keyId) {
    return { actorType: "user", actorId: actor.userId, actedVia: { kind: "user_key", keyId: actor.keyId, keyName: actor.keyName ?? null } };
  }
  if (actor.source === "mcp_oauth" && actor.grantId) {
    return {
      actorType: "user",
      actorId: actor.userId,
      actedVia: { kind: "assistant_grant", grantId: actor.grantId, clientId: actor.clientId ?? null, clientName: actor.clientName ?? null },
    };
  }
  return null;
}

/**
 * Mount on the API router, after the actor is set and the JSON body is parsed: the rest of the chain runs inside the
 * request's origin. A route that reads a multipart body awaits its parser, so its rows stay inside the context too.
 * A request with no such origin keeps any origin its caller already runs under.
 */
export function activityOriginContext() {
  return (req: Request, _res: Response, next: NextFunction) => {
    const origin = activityOriginOfActor(req.actor);
    if (!origin) {
      next();
      return;
    }
    storage.run(origin, next);
  };
}
