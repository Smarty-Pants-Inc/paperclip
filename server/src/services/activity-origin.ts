import { AsyncLocalStorage } from "node:async_hooks";
import type { NextFunction, Request, Response } from "express";
import { sanitizeRecord } from "../redaction.js";

/**
 * How a person's (or an agent's) change reached this server: through one of their API keys, through an assistant
 * they connected, or another origin a caller runs its work under. The server stores it in the activity row's own
 * `acted_via` column, which no caller can write; it is read only from there. Its names are labels shown beside the
 * actor, never authority: a key's name is what its owner typed, and an assistant's name is the name the assistant
 * registered for itself.
 *
 * A row carries it only when it is the origin of the request that made that row. A row whose origin is not known
 * for certain carries none: a missing label is acceptable, a wrong one never is.
 *
 * `details.actedVia` is not this: before the column existed a caller could write any `details`, so a `details.actedVia`
 * on an older row is the caller's own data and is never read as an origin. New writes drop a supplied one.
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
  /** Snapshot of the request's verified companies. Never part of the stored label. */
  companyIds: ReadonlySet<string>;
  actedVia: ActedVia;
};

/** The origin a request runs under, and whether it still applies: it ends when the request's response ends. */
type OriginFrame = { origin: ActivityOrigin; open: boolean };

const storage = new AsyncLocalStorage<OriginFrame | null>();

export function runWithActivityOrigin<T>(origin: ActivityOrigin, fn: () => T): T {
  return storage.run({ origin, open: true }, fn);
}

/**
 * Runs `fn`, and all the work it starts, with no origin. For work that serves more than the request that happened to
 * start it: a group commit that writes other requests' rows, or a scheduler's timer that runs queued work.
 */
export function runOutsideActivityOrigin<T>(fn: () => T): T {
  return storage.run(null, fn);
}

/**
 * The origin of the request running now, while it is still open. Capture it where an input is made, inside its own
 * request, when the input is written later or together with other requests' inputs.
 */
export function currentActivityOrigin(): ActivityOrigin | null {
  const frame = storage.getStore();
  return frame?.open ? frame.origin : null;
}

/**
 * What a row carries in its `acted_via` column; null unless both actor and company match the verified request.
 * `madeUnder` is the origin captured where the row's input was made (null: made with none); when it is not
 * given, the origin is the request running now.
 */
export function activityOriginFor(
  row: { companyId: string; actorType: string; actorId: string },
  madeUnder?: ActivityOrigin | null,
): ActedVia | null {
  const origin = madeUnder === undefined ? currentActivityOrigin() : madeUnder;
  if (!origin || row.actorType !== origin.actorType || row.actorId !== origin.actorId) return null;
  if (!origin.companyIds.has(row.companyId)) return null;
  return origin.actedVia;
}

/** Details as a caller supplied them, less any `actedVia`: a row's origin is set only from the verified request. */
export function withoutActedVia<T extends Record<string, unknown> | null>(details: T): T {
  if (!details || !(ACTED_VIA_FIELD in details)) return details;
  const { [ACTED_VIA_FIELD]: _supplied, ...rest } = details;
  return rest as T;
}

/**
 * An activity row that a service inserts directly (not through `logActivity`), with its `acted_via` column set under
 * the same actor and company checks. The label passes the same credential redaction as
 * activity details. The row's `details` are left as the service built them.
 */
export function withActedVia<T extends { companyId: string; actorType?: string | null; actorId?: string | null }>(
  row: T,
): T & { actedVia?: Record<string, unknown> } {
  if (!row.actorType || !row.actorId) return row;
  const actedVia = activityOriginFor({ companyId: row.companyId, actorType: row.actorType, actorId: row.actorId });
  if (!actedVia) return row;
  return { ...row, [ACTED_VIA_FIELD]: sanitizeRecord(actedVia) };
}

/** The origin of a request's verified actor: a person's API key or a person's assistant connection; null otherwise. */
export function activityOriginOfActor(actor: Request["actor"] | undefined): ActivityOrigin | null {
  if (actor?.type !== "board" || !actor.userId) return null;
  if (actor.source === "board_key" && actor.keyId) {
    // A key without a company limit still proves only the active memberships seen at authentication.
    // Never infer scope from the destination of a fan-out write or from instance admin status.
    const memberships = actor.companyIds ?? [];
    const companyIds = actor.keyCompanyId === null ? memberships : memberships.filter((id) => id === actor.keyCompanyId);
    return {
      actorType: "user",
      actorId: actor.userId,
      companyIds: new Set(companyIds),
      actedVia: { kind: "user_key", keyId: actor.keyId, keyName: actor.keyName ?? null },
    };
  }
  if (actor.source === "mcp_oauth" && actor.grantId) {
    // Personal grants authorize only the one company the person approved.
    return {
      actorType: "user",
      actorId: actor.userId,
      companyIds: new Set(actor.companyIds?.length === 1 ? actor.companyIds : []),
      actedVia: { kind: "assistant_grant", grantId: actor.grantId, clientId: actor.clientId ?? null, clientName: actor.clientName ?? null },
    };
  }
  return null;
}

/**
 * Mount on the API router, after the actor is set and the JSON body is parsed: the rest of the chain runs inside the
 * request's origin. A route that reads a multipart body awaits its parser, so its rows stay inside the context too.
 * A request with no such origin keeps any origin its caller already runs under. The origin ends when the response
 * ends: work still running after that (a job the request queued, a timer it set) writes no label.
 */
export function activityOriginContext() {
  return (req: Request, res: Response, next: NextFunction) => {
    const origin = activityOriginOfActor(req.actor);
    if (!origin) {
      next();
      return;
    }
    const frame: OriginFrame = { origin, open: true };
    const end = () => {
      frame.open = false;
    };
    res.once("finish", end);
    res.once("close", end);
    storage.run(frame, next);
  };
}
