import type { RequestHandler } from "express";
import type { Db } from "@paperclipai/db";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { beforeChangeUnderTheirName } from "../services/message-credential.js";

/**
 * What a page sends when it only looks, and the reader's own read and inbox state. Whole paths: a request that matches none of
 * them exactly counts as a write, which costs the person one more message.
 */
const LOOKS = [
  /^\/api\/issues\/[^/]+\/(read|inbox-archive|file-resources\/availability|tree-control\/preview)\/?$/i,
  /^\/api\/plugins\/[^/]+\/(data\/[^/]+|bridge\/data)\/?$/i,
  /^\/api\/companies\/[^/]+\/(record-databases\/[^/]+\/records\/query|records\/batch-hydrate)\/?$/i,
];
/** An app's sign-in comes back with a GET and finishes the card that asked for it, also one that an agent started. */
const FINISHES_A_SIGN_IN = /^\/api\/tools\/(oauth\/(cloud-connector\/|paperclip-id\/)?callback|vercel-connect\/callback)\/?$/i;

/**
 * Before any write by a Paperclip support session, which works under the owner's own name: the owner's chat messages can no
 * longer answer cards and approvals for them, until they write again. Whatever the write is, an agent's running turn may read
 * it as the owner's word: an edited message, an answered question, a declined review with its reason, another task's text.
 * A write goes on only after this. Other sessions pass straight through.
 */
export function supportSessionChanges(db: Db): RequestHandler {
  return (req, _res, next) => {
    const { actor } = req;
    if (!isCloudSupportSession(actor) || !actor.userId) return next();
    const path = req.originalUrl.split("?")[0]!;
    const onlyLooks = ["GET", "HEAD", "OPTIONS"].includes(req.method) ? !FINISHES_A_SIGN_IN.test(path) : LOOKS.some((look) => look.test(path));
    if (onlyLooks) return next();
    beforeChangeUnderTheirName(db, actor.userId, actor.companyIds ?? []).then(() => next(), next);
  };
}
