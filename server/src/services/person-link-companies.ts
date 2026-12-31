import { and, eq, gt } from "drizzle-orm";
import { personLinks, type Db } from "@paperclipai/db";
import { forbidden } from "../errors.js";
import { sha256Hex } from "./primary-agent-link-trust.js";

export type CompanyPress = { id: string; cookie: string; sessionId: string };
type Target = { userId: string; companyId: string; peerCompanyId: string; peerUserId: string; peerServer: string };

// The caller supplies no account or server: the route derives both from this
// login's confirmed step. Check under lock again at every write, including the
// far company accepting a claim. Old standalone claims never match a step.
export async function companyPress(tx: Db, target: Target, proof: CompanyPress | { claim: string }) {
  const [link] = await tx.select().from(personLinks).where(and(
    eq(personLinks.state, "linked"), eq(personLinks.userId, target.userId), eq(personLinks.peer, target.peerServer),
    eq(personLinks.otherId, target.peerUserId), gt(personLinks.deadline, new Date()),
    "claim" in proof ? undefined : eq(personLinks.id, proof.id),
  )).for("update");
  const choice = link?.selection.find(c => c.local === target.companyId && c.remote === target.peerCompanyId);
  if (!link || !choice || ("claim" in proof ? choice.claimId !== proof.claim :
      link.sessionId !== proof.sessionId || link.cookieHash !== sha256Hex(proof.cookie))) {
    throw forbidden("Link these accounts in the same browser first.", { code: "claim_invalid" });
  }
  return async (patch: { claimId?: string; linkId?: string }) => {
    // A claim or half lock may have outlasted the round since we locked
    // this step. Roll the company write back rather than extending consent.
    if (link.deadline.getTime() <= Date.now()) {
      throw forbidden("The account link round has expired.", { code: "claim_expired" });
    }
    await tx.update(personLinks).set({
      selection: link.selection.map(c => c === choice ? { ...c, ...patch } : c),
    }).where(eq(personLinks.step, link.step));
  };
}

export async function selectedPeer(db: Db, id: string, userId: string) {
  const [row] = await db.select({ server: personLinks.peer, userId: personLinks.otherId }).from(personLinks)
    .where(and(eq(personLinks.id, id), eq(personLinks.userId, userId), eq(personLinks.state, "linked")));
  if (!row?.userId) throw forbidden("No such account link");
  return { server: row.server, userId: row.userId };
}
