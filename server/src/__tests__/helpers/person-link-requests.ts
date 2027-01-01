// Sign only for a disposable fixture with its own in-memory master key.
// Leave the material on its own instance; return no key or statement to the test runner.
import { createDecipheriv, createPrivateKey, randomUUID, sign } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import { companyMemberships, personLinkSigningKeys, primaryAgentLinks, type Db } from "@paperclipai/db";

type Site = { origin: string; db: Db };
export async function makeRequest(from: Site, to: Site, request: Record<string, unknown>) {
  const [original] = await from.db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot,"active"));
  const key = await (await fetch(from.origin + "/api/person-links/exchange/key")).json();
  const box = original!.privateKeyMaterial as Record<string,string>;
  const decoder = createDecipheriv("aes-256-gcm",Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!,"hex"),Buffer.from(box.iv!,"base64"));
  decoder.setAuthTag(Buffer.from(box.tag!,"base64"));
  const signingKey = createPrivateKey(Buffer.concat([decoder.update(Buffer.from(box.ciphertext!,"base64")), decoder.final()]));
  const bytes = Buffer.from(JSON.stringify({
    purpose:"paperclip.person-links.v1", from:from.origin, to:to.origin, nonce:randomUUID(),
    at:Date.now(), kid:key.kid, key, request,
  }));
  const signature = sign("sha256",bytes,{ key:signingKey, dsaEncoding:"ieee-p1363" });
  // With `whole`, the answer comes back word for word too: its status, the names of its headers and its text.
  return async (kind = String(request.kind), whole = false) => {
    const answer = await fetch(to.origin + "/api/person-links/exchange/" + kind, {
      method:"POST", headers:{ "content-type":"application/json" },
      body:JSON.stringify({ message:bytes.toString("base64url"),signature:signature.toString("base64url") }),
    });
    const text = await answer.text(), data = JSON.parse(text);
    return { status:answer.status, state:data.state, fields:Object.keys(data).sort(),
      ...(whole && { words:[answer.status,[...answer.headers.keys()].join(),text].join(" ") }) };
  };
}

/** The links of a person's main agents, in the companies that the person belongs or belonged to. */
export const agentLinksOf = (db: Db, userId: string) => db.select().from(primaryAgentLinks).where(and(
  inArray(primaryAgentLinks.companyId,db.select({ id:companyMemberships.companyId }).from(companyMemberships).where(and(
    eq(companyMemberships.principalType,"user"),eq(companyMemberships.principalId,userId)))),
  eq(primaryAgentLinks.userId,userId)));

/** Nobody reaches this server while the work runs, neither the other server nor a browser. */
export async function offline(site: { origin: string; http: import("node:http").Server }, work: () => Promise<void>) {
  const url = new URL(site.origin);
  await new Promise<void>(resolve => site.http.close(() => resolve()));
  try { await work(); }
  finally { await new Promise<void>(resolve => site.http.listen(Number(url.port),url.hostname,resolve)); }
}

/** This server takes a call of this kind about a company link, but the line breaks before its answer is through. */
export function loseAnswers(site: { http: import("node:http").Server }, kind: string) {
  let lost = 0;
  const cut = (req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) => {
    const statement = req.headers["paperclip-primary-agent-link-assertion"];
    if (typeof statement !== "string" || JSON.parse(Buffer.from(statement.split(".")[1]!,"base64url").toString()).kind !== kind) return;
    res.end = () => { lost++; req.socket.destroy(); return res; };
  };
  site.http.prependListener("request",cut);
  return { lost:() => lost, off:() => { site.http.off("request",cut); } };
}
