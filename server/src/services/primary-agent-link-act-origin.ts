import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Where a call came from when an act over a primary agent link runs it: the half, the act and a readable name built
 * only from the receiving half's own stored fields. The act runs its call inside this context, and every activity row
 * that call writes as the acting primary agent carries it, so the server's activity view shows the origin.
 */
export type PrimaryAgentLinkActOrigin = {
  linkId: string;
  actId: string;
  /** The local primary agent the call runs as. */
  agentId: string;
  /** For example "Ada's Smarty on Acorn, over the link (b.example.test)". */
  label: string;
  /** The name the other server gave itself, at most 80 characters: shown only as its claim. */
  claimedName?: string | null;
};

const storage = new AsyncLocalStorage<PrimaryAgentLinkActOrigin>();

export function runWithPrimaryAgentLinkActOrigin<T>(origin: PrimaryAgentLinkActOrigin, fn: () => Promise<T>): Promise<T> {
  return storage.run(origin, fn);
}

/** The origin of the act running now, for an activity row its acting agent writes; null outside an act. */
export function primaryAgentLinkActOriginFor(actor: { actorType: string; actorId: string }) {
  const origin = storage.getStore();
  if (!origin || actor.actorType !== "agent" || actor.actorId !== origin.agentId) return null;
  return { linkId: origin.linkId, actId: origin.actId, origin: origin.label,
    ...(origin.claimedName ? { otherServerClaimsName: origin.claimedName } : {}) };
}
