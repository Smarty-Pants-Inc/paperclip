import type { Request, Response } from "express";
import { z } from "zod";
import type { Db } from "@paperclipai/db";
import { resolveWorkspaceHandoffLocalKey } from "../auth/workspace-login-handoff.js";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { selectedPeer } from "../services/person-link-companies.js";
import { HttpError } from "../errors.js";
import { primaryAgentLinkService, PrimaryAgentLinkConflict } from "../services/primary-agent-links.js";
import { authenticate, choice, login, published, rotate, secret } from "../services/person-link-exchange.js";
import { primaryAgentLinkOwnOrigin, sha256Hex } from "../services/primary-agent-link-trust.js";
import {
  begin, bind, confirm, dismissNotice, legacyLinks, myCompanies, nextNotice, notices, on, preview, receive, session, stop, token, windowMs,
} from "../services/person-links.js";

function refuse(res: Response) {
  res.status(403).json({ error: "Could not confirm this account link." });
}

// The routes themselves are registered in primary-agent.ts, beside the ones of the links that they make.
export function personLinkExchangeHandlers(db: Db) {
  return {
    async key(_req: Request, res: Response) {
      try {
        res.json(await published(db));
      } catch { refuse(res); }
    },
    async call(req: Request<{ kind: string }>, res: Response) {
      try {
        const signed = await authenticate(db, req.params.kind, req.body);
        const answer = signed && await receive(db, signed.peer, signed.request);
        if (!answer) return refuse(res);
        res.json(answer);
      } catch { refuse(res); }
    },
  };
}

const step = z.uuid();
const origin = z.string().max(2048);
const challenge = z.string().regex(/^[0-9a-f]{64}$/);
const action = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("start"), peer: origin, account: login.shape.id, companies: z.array(z.uuid()).max(64) }),
  z.strictObject({ kind: z.literal("visit"), peer: origin, round: step, deadline: z.iso.datetime().optional() }),
  z.strictObject({ kind: z.literal("bind"), round: step, id: step, challenge }),
  z.strictObject({ kind: z.literal("read"), id: step, code: secret }),
  z.strictObject({ kind: z.literal("confirm"), id: step, account: login.shape.id, other: login.shape.id, companies: z.array(choice).max(64) }),
  choice.extend({ kind: z.literal("claim"), id: step }),
  choice.extend({ kind: z.literal("redeem"), id: step, claimToken: z.string().min(1).max(256) }),
  z.strictObject({ kind: z.literal("rotate"), step: z.enum(["begin", "complete", "emergency"]) }),
  z.strictObject({ kind: z.literal("cancel"), id: step }),
  z.strictObject({ kind: z.literal("unlink"), id: step }),
  z.strictObject({ kind: z.literal("dismiss"), event: step }),
]);

async function current(db: Db, req: Request) {
  const actor = req.actor;
  // A sign-in without a password isn't fresh, and with this key the server takes such ones.
  if (resolveWorkspaceHandoffLocalKey() || actor.type !== "board" || actor.source !== "session" || !actor.userId || !actor.sessionId
    || isCloudSupportSession(actor) || req.headers.authorization) return null;
  return session(db, actor.userId, actor.sessionId);
}

const stale = (created: Date) => Date.now() - created.getTime() > windowMs || created.getTime() > Date.now();

export function personLinkHandlers(db: Db) {
  const companies = primaryAgentLinkService(db);
  async function notice(req: Request, res: Response) {
    res.set("Cache-Control", "no-store");
    const person = await current(db, req);
    if (!person) return refuse(res);
    res.json({ userId: person.account.id, notice: await nextNotice(db, person) });
  }
  async function overview(req: Request, res: Response) {
    res.set("Cache-Control", "no-store");
    const person = await current(db, req);
    if (!person) return refuse(res);
    const memberships = await myCompanies(db, person.account.id);
    res.json({
      legacy: await legacyLinks(db, person.account.id, memberships),
      companies: memberships,
      account: person.account, fresh: !stale(person.createdAt), enabled: await on(db), links: await notices(db, person),
    });
  }

  async function act(req: Request<{ kind: string }>, res: Response) {
    res.set("Cache-Control", "no-store");
    const person = await current(db, req);
    if (!person) {
      res.status(403).json({ error: "Sign in on this server.", code: "signed_in_person_required" });
      return;
    }
    const own = primaryAgentLinkOwnOrigin(db);
    if (!own || req.header("origin") !== own || !req.is("application/json")) return refuse(res);
    const input = action.safeParse({ ...req.body, kind: req.params.kind });
    if (!input.success) return refuse(res);
    const data = input.data;
    if (data.kind === "rotate") {
      if (!req.actor.isInstanceAdmin || stale(person.createdAt)) return refuse(res);
      res.json({ rotated: await rotate(db, data.step, person.account.id) });
      return;
    }
    if (data.kind === "dismiss") {
      if (!await dismissNotice(db, person, data.event)) return refuse(res);
      res.json({ ok: true });
      return;
    }
    if ("account" in data && (data.account !== person.account.id || stale(person.createdAt))) return refuse(res);

    const secure = own.startsWith("https:");
    const name = (id: string) => (secure ? "__Host-" : "") + "person-link-" + id;
    const read = (id: string) => req.headers.cookie?.split(/;\s*/).find(v => v.startsWith(name(id) + "="))?.split("=")[1] ?? "";
    const options = { secure, path: "/", httpOnly: true, sameSite: "strict" as const };
    try {
      if (data.kind === "start" || data.kind === "visit") {
        const cookie = token();
        const row = data.kind === "start"
          ? await begin(db, person, data.peer, cookie, undefined, data.companies)
          : await begin(db, person, data.peer, cookie, data.round, [], data.deadline);
        if (!row) return refuse(res);
        res.cookie(name(row.deciding ? row.round! : row.id!), cookie, { ...options, maxAge: windowMs });
        res.json(row.deciding ? { round: row.round, deadline: row.deadline } : { id: row.id, challenge: sha256Hex(cookie) });
        return;
      }
      if (data.kind === "claim" || data.kind === "redeem") {
        const actor = person.account.id;
        const peer = { ...await selectedPeer(db, data.id, actor), companyId: data.remote };
        const proof = { id: data.id, sessionId: person.id, cookie: read(data.id) };
        if (data.kind === "claim") {
          res.status(201).json(await companies.createAccountLinkClaim(data.local, actor, { peer }, proof));
        } else {
          const result = await companies.linkOwnAccount(data.local, actor, { peer, claimToken: data.claimToken }, proof);
          res.status(result.created ? 201 : 200).json({ created: result.created, remade: result.remade, link: { id: result.link?.id } });
        }
        return;
      }
      const result = data.kind === "bind" ? await bind(db, person, read(data.round), data.round, data.id, data.challenge)
        : data.kind === "read" ? await preview(db, person, read(data.id), data.id, data.code)
        : data.kind === "confirm" ? await confirm(db, person, read(data.id), data.id, data.other, data.companies)
        : await stop(db, person, data.id, data.kind === "unlink");
      if (!result) return refuse(res);
      if (data.kind === "bind") {
        res.cookie(name(data.id), read(data.round), { ...options, maxAge: windowMs });
        res.clearCookie(name(data.round), options);
      }
      if (data.kind === "cancel" || data.kind === "unlink") res.clearCookie(name(data.id), options);
      res.json(result);
    } catch (error) {
      if (error instanceof PrimaryAgentLinkConflict) {
        res.status(409).json({ error: "This company is already linked.", code: error.code, link: null });
      } else if (error instanceof HttpError) {
        const code = (error.details as { code?: string } | undefined)?.code;
        res.status(error.status).json({ error: "Could not link these companies.", code });
      } else refuse(res);
    }
  }
  return { notice, overview, act };
}
