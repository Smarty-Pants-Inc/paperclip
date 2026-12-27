// Fork: the revoked organization grant on which a connection keeps what an edit or a reconnect took off it.
import type { connectionGrants } from "@paperclipai/db";

type GrantState = Pick<typeof connectionGrants.$inferSelect, "kind" | "status" | "isDefault" | "providerTenant">;

/** What `keepRefsTakenOff` writes on that grant, and nothing else does. No request can name it. */
export const TAKEN_OFF_REFS_GRANT = { keepsTakenOffRefs: true } as const;

/**
 * Whether a grant only keeps refs taken off its connection (`keepRefsTakenOff`).
 * It never authorized anybody. A reader that also counts revoked grants, to
 * tell an ended access from none at all, leaves it out. It goes by the grant's
 * own mark: who revoked a grant is no longer on record once that agent is
 * deleted.
 */
export function keepsTakenOffRefs(grant: GrantState): boolean {
  return grant.providerTenant?.keepsTakenOffRefs === true
    && grant.kind === "organization" && grant.status === "revoked" && !grant.isDefault;
}
