// Smarts, the living documents: the addresses a page talks to. The live
// connection itself is in smarts/passthrough.ts.
import { Router, type Request, type Response } from "express";
import { and, eq } from "drizzle-orm";
import { agents, authSessions, documents, issueAttachments, issueDocuments, smartDocuments, smartFiles, type Db } from "@paperclipai/db";
import { newSmartOnTaskSchema, newSmartThreadSchema, putSmartFileSchema, smartAnswerSchema, smartFiguresQuerySchema, type OpenSmart, type SmartComments, type SmartFigures, type SmartRefusal, type SmartRefusalCode, type SmartRights } from "@paperclipai/shared";
import { z } from "zod";
import { HttpError } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { signInWasUnread } from "../services/membership-read-cache.js";
import { accessService, instanceSettingsService, issueService, logActivity } from "../services/index.js";
import { assertNotSupportSession } from "../services/cloud-support-session.js";
import { readSmartFigures } from "../smarts/figures.js";
import { makeSmart } from "../smarts/make.js";
import { passOn } from "../smarts/passthrough.js";
import type { SmartsSupervisor } from "../smarts/supervisor.js";
import { assertCompanyAccess, assertInstanceAdmin, getAccessibleResource, getActorInfo } from "./authz.js";
import { decideIssueAccess } from "./issue-access.js";
import { assertMayWriteConversation } from "./primary-agent-gates.js";

const REFUSED = {
  "signed-out": [401, "You're signed out of Paperclip. Sign in, then open this document again."],
  "not-found": [404, "This document doesn't exist, or you can't open the task it's in."],
  "people-only": [403, "Agents can't open a Smart yet."],
  "no-lists": [403, "This key may not read the company's lists."],
  "no-figure": [400, "There's no such figure."],
  "smarts-off": [409, "Smarts are switched off here."],
  starting: [503, "Smarts are starting. This can take 20 seconds."],
  failed: [503, "Smarts aren't working right now."],
  "no-file": [404, "This picture is no longer among the task's attachments."],
  "no-version": [404, "This version doesn't exist."],
  "too-many": [429, "You've asked for this too many times at once. Try again in a moment."],
} as const satisfies Record<SmartRefusalCode, readonly [number, string]>;
const READ_ONLY = { code: "read-only", say: "You can read this document, but not change it." } as const;
const LOCKED = { code: "locked", say: "This document is locked. You can read it, but not change it." } as const;

const uuid = z.guid();
/** Of one person or agent: so many reads of a history or of figures wait their turn. More than anybody clicks. */
const READS_WAITING = 20;
/** And no longer than this: who they are was looked up when they asked. */
const READ_WAITS_MS = 10_000;
/** The editor names a picture by a hash of what is in it. */
const FILE_KEY = /^[\w%=+-]{1,200}$/;

function refuse(res: Response, code: SmartRefusalCode) {
  const [status, error] = REFUSED[code];
  if (code === "starting" || code === "too-many") res.setHeader("Retry-After", "2");
  res.status(status).json({ code, error } satisfies SmartRefusal);
}

export function smartDocumentRoutes(db: Db, smarts: Pick<SmartsSupervisor, "address" | "state" | "look" | "comments">, { people }: { people: boolean }) {
  const router = Router();
  const access = accessService(db);
  const settings = instanceSettingsService(db);
  const issuesSvc = issueService(db);

  /** The switch is on, and a person asks, or an agent where that is allowed. Else it is answered here. */
  async function open(req: Request, res: Response, agentsToo = false): Promise<boolean> {
    // If the sign-in couldn't be read, that's no answer about this person, neither a yes nor a no: they may be asked about again.
    if (req.actor.type === "none") return refuse(res, signInWasUnread() ? "failed" : "signed-out"), false;
    if (!(req.actor.type === "board" ? req.actor.userId : agentsToo && req.actor.agentId)) return refuse(res, "people-only"), false;
    assertNotSupportSession(req.actor);
    // Not from memory, which may be 2 seconds old: whoever is asked about because this has changed isn't asked about again.
    const on = people && (await settings.getExperimentalReadOnly()).enableSmarts;
    // The switch may have been turned in another server, and this one not have heard of it.
    if (on === (smarts.state() === "off")) void smarts.look();
    if (!on) refuse(res, "smarts-off");
    return on;
  }

  /** A Smart and its task, if this person may read it: by the rule that Paperclip reads any document of a task by. */
  async function readable(req: Request, res: Response, agentsToo = false) {
    if (!(await open(req, res, agentsToo))) return null;
    const id = uuid.safeParse(req.params.id);
    const [smart] = !id.success ? [] : await db
      .select({ id: documents.id, title: documents.title, lockedAt: documents.lockedAt, key: issueDocuments.key, issueId: issueDocuments.issueId })
      .from(smartDocuments)
      .innerJoin(documents, and(eq(documents.id, smartDocuments.documentId), eq(documents.companyId, smartDocuments.companyId)))
      .innerJoin(issueDocuments, and(eq(issueDocuments.documentId, documents.id), eq(issueDocuments.companyId, smartDocuments.companyId)))
      .where(eq(smartDocuments.documentId, id.data));
    const [, error] = REFUSED["not-found"];
    // First whether they may read it, also when they want to change something: a reader is told more than a stranger.
    const asRead = Object.create(req, { method: { value: "GET" } }) as Request;
    const issue = await getAccessibleResource(asRead, res, smart ? issuesSvc.getReadAccessContextById(smart.issueId) : null, error, { code: "not-found", error });
    if (!smart || !issue) return null;
    if (!(await decideIssueAccess(access, asRead, issue, "issue:read")).allowed) return refuse(res, "not-found"), null;
    return { smart, issue };
  }
  type Readable = NonNullable<Awaited<ReturnType<typeof readable>>>;

  /** What this person may do, by the rules that hold when a person writes any document of this task. */
  async function rightsOf(req: Request, { smart, issue }: Readable): Promise<SmartRights> {
    const mayWrite = async () => {
      // The same checks look at the kind of request. This one only asks, so it says what the answer is for.
      const asWrite = Object.create(req, { method: { value: "PUT" } }) as Request;
      try {
        assertCompanyAccess(asWrite, issue.companyId);
        await assertMayWriteConversation(db, asWrite, issue);
        return true;
      } catch (err) {
        if (err instanceof HttpError && err.status < 500) return false;
        throw err;
      }
    };
    if (!(await mayWrite())) return { read: true, write: false, why: READ_ONLY };
    if (smart.lockedAt) return { read: true, write: false, why: LOCKED };
    return { read: true, write: true };
  }

  const you = (req: Request) => ({ id: req.actor.userId!, name: req.actor.userName?.trim() || req.actor.userEmail || "Someone" });

  async function describe(req: Request, found: Readable): Promise<OpenSmart> {
    const { smart, issue } = found;
    const task = await issuesSvc.getById(issue.id);
    return {
      id: smart.id,
      key: smart.key,
      title: smart.title ?? "",
      task: { id: issue.id, identifier: task?.identifier ?? null, title: task?.title ?? "", companyId: issue.companyId, projectId: issue.projectId },
      you: you(req),
      may: await rightsOf(req, found),
    };
  }

  router.get("/smarts/:id", async (req, res) => {
    const found = await readable(req, res);
    if (found) res.json(await describe(req, found));
  });

  // Asked by the documents' process too, with the person's own sign-in: when they open the document, for each of their edits,
  // and when something has changed that this answer is read from. Whatever is read here, also in the checks it calls, needs a
  // trigger that says so (migration "smart_rights"), and may not come from memory; smart-rights.integration.test.ts looks for both.
  router.get("/smarts/:id/may", async (req, res) => {
    const found = await readable(req, res);
    if (!found) return;
    const rights = await rightsOf(req, found);
    // Nothing changes when a sign-in runs out, so the answer says when that will be.
    const [signIn] = req.actor.sessionId ? await db.select({ until: authSessions.expiresAt }).from(authSessions).where(eq(authSessions.id, req.actor.sessionId)) : [];
    if (req.actor.source === "session" && !signIn) return refuse(res, "signed-out");
    res.json({ ...rights, until: signIn?.until, you: you(req) });
  });

  /**
   * What takes long to read, one after the other for each person or agent: an earlier version is put together from every
   * edit before it, and figures count the whole company.
   */
  const reads = new Map<string, (() => void)[]>(); // those who wait, for everybody of whom something is being read
  async function inTurn(req: Request, res: Response, read: () => Promise<void>) {
    const reader = getActorInfo(req).actorId;
    const line = reads.get(reader);
    if (!line) reads.set(reader, []);
    else if (line.length >= READS_WAITING) return refuse(res, "too-many");
    else {
      const how = await new Promise<"called" | "late" | "gone">((resolve) => {
        const end = (why: "called" | "late" | "gone") => {
          clearTimeout(patience);
          res.off("close", gone);
          const at = line.indexOf(called);
          if (at >= 0) line.splice(at, 1);
          resolve(why);
        };
        const called = () => end("called"), gone = () => end("gone");
        const patience = setTimeout(() => end("late"), READ_WAITS_MS);
        res.once("close", gone);
        line.push(called);
      });
      if (how === "late") return refuse(res, "too-many");
      if (how === "gone") return;
    }
    try {
      await read();
    } finally {
      const next = reads.get(reader)![0];
      if (next) next();
      else reads.delete(reader);
    }
  }

  router.get(["/smarts/:id/history", "/smarts/:id/at/:seq"], async (req, res) => {
    if (!(await open(req, res))) return;
    await inTurn(req, res, async () => {
      const found = await readable(req, res);
      if (!found) return;
      const to = smarts.address();
      if (!to) return refuse(res, smarts.state() === "starting" ? "starting" : "failed");
      const seq = req.params.seq === undefined ? null : String(req.params.seq);
      if (seq !== null && !/^\d{1,18}$/.test(seq)) return refuse(res, "no-version");
      await passOn(to, `/documents/${found.smart.id}/${seq === null ? "history" : `at/${seq}`}`, res).catch((err) => {
        if (res.headersSent) throw err;
        refuse(res, "failed");
      });
    });
  });

  // The figures of a dashboard, each as whoever asks may see it: a page asks with its person's sign-in, an agent with its own key.
  // Nobody can ask as somebody else, and the documents' process never asks for any (smarts/figures.ts).
  router.get("/smarts/:id/figures", async (req, res) => {
    if (!(await open(req, res, true))) return;
    const { actor } = req;
    if (actor.type === "agent" && actor.source === "agent_key" && actor.keyScope?.kind === "task_bridge") return refuse(res, "no-lists");
    const query = smartFiguresQuerySchema.safeParse(req.query);
    if (!query.success) return refuse(res, "no-figure");
    await inTurn(req, res, async () => {
      const found = await readable(req, res, true);
      if (!found) return;
      const at = new Date().toISOString();
      const figures = await readSmartFigures(db, actor, found.issue.companyId, query.data.show);
      res.setHeader("Cache-Control", "no-store");
      res.json({ at, figures } satisfies SmartFigures);
    });
  });

  /** The agent of this document's task, as a question mark by this person starts it (services/document-annotations.ts). */
  async function agentToAsk(req: Request, { issue }: Readable): Promise<string | null> {
    const task = await issuesSvc.getById(issue.id);
    if (!task?.assigneeAgentId || task.status === "done" || task.status === "cancelled") return null;
    if (task.conversationAgentId && !(task.assigneeAgentId === task.conversationAgentId && task.conversationUserId === req.actor.userId)) return null;
    const [agent] = await db.select({ name: agents.name }).from(agents).where(eq(agents.id, task.assigneeAgentId));
    return agent?.name ?? null;
  }

  router.get("/smarts/:id/comments", async (req, res) => {
    const found = await readable(req, res);
    if (!found) return;
    const comments = smarts.comments();
    if (!comments) return refuse(res, "failed");
    res.json({ ...(await comments.list(found.smart.id)), asks: await agentToAsk(req, found) } satisfies SmartComments);
  });

  /**
   * Whoever may write on this task may comment on its documents: the rule that Paperclip has for any document. A lock keeps
   * the text as it is, not the talk about it; only a new comment needs a mark in the text.
   */
  async function commenting(req: Request, res: Response, marks = false) {
    const found = await readable(req, res);
    if (!found) return null;
    const { why } = await rightsOf(req, found);
    if (why && (marks || why.code !== "locked")) {
      res.status(403).json({ code: why.code, error: why.code === "locked" ? why.say : "You can read this document, but not comment on it." } satisfies SmartRefusal);
      return null;
    }
    const comments = smarts.comments();
    if (!comments) return refuse(res, "failed"), null;
    return { comments, id: found.smart.id, userId: req.actor.userId! };
  }
  const threadOf = (req: Request) => uuid.safeParse(req.params.thread).data ?? "00000000-0000-0000-0000-000000000000";

  router.post("/smarts/:id/comments", validate(newSmartThreadSchema), async (req, res) => {
    const on = await commenting(req, res, true);
    if (!on) return;
    const { thread, ...comment } = req.body;
    await on.comments.begin(on.id, { ...comment, threadId: thread, userId: on.userId });
    res.status(201).json({ ok: true });
  });

  router.post("/smarts/:id/comments/:thread/answers", validate(smartAnswerSchema), async (req, res) => {
    const on = await commenting(req, res);
    if (!on) return;
    await on.comments.answer(on.id, threadOf(req), req.body.text, on.userId);
    res.status(201).json({ ok: true });
  });

  router.put("/smarts/:id/comments/:thread/:comment/question", async (req, res) => {
    const on = await commenting(req, res);
    if (!on) return;
    await on.comments.ask(on.id, threadOf(req), uuid.safeParse(req.params.comment).data ?? "00000000-0000-0000-0000-000000000000", on.userId);
    res.json({ ok: true });
  });

  router.put("/smarts/:id/comments/:thread/resolved", async (req, res) => {
    const on = await commenting(req, res);
    if (!on) return;
    await on.comments.resolve(on.id, threadOf(req), on.userId);
    res.json({ ok: true });
  });

  router.get("/smarts/:id/files/:key", async (req, res) => {
    const found = await readable(req, res);
    if (!found) return;
    const [file] = await db.select({ attachmentId: smartFiles.attachmentId }).from(smartFiles)
      .where(and(eq(smartFiles.documentId, found.smart.id), eq(smartFiles.key, String(req.params.key))));
    if (!file) return refuse(res, "no-file");
    // Paperclip's own address asks about the person again, and says how the file may be shown.
    res.setHeader("Cache-Control", "no-store");
    res.redirect(302, `/api/attachments/${file.attachmentId}/content`);
  });

  router.put("/smarts/:id/files/:key", validate(putSmartFileSchema), async (req, res) => {
    const found = await readable(req, res);
    if (!found) return;
    const { smart, issue } = found;
    const rights = await rightsOf(req, found);
    if (rights.why) {
      res.status(403).json({ code: rights.why.code, error: rights.why.say } satisfies SmartRefusal);
      return;
    }
    const key = String(req.params.key);
    // Only an attachment of this document's own task: else a picture would lead out of what its readers may see.
    const [attachment] = await db.select({ id: issueAttachments.id }).from(issueAttachments)
      .where(and(eq(issueAttachments.id, req.body.attachmentId), eq(issueAttachments.companyId, issue.companyId), eq(issueAttachments.issueId, issue.id)));
    if (!attachment || !FILE_KEY.test(key)) return refuse(res, "no-file");
    // The same picture saved again brings its new attachment. The one from before may be deleted, and the page still shows the picture.
    const holds = { attachmentId: attachment.id, createdByUserId: req.actor.userId };
    await db.insert(smartFiles).values({ documentId: smart.id, key, ...holds }).onConflictDoUpdate({ target: [smartFiles.documentId, smartFiles.key], set: holds });
    const actor = getActorInfo(req);
    await logActivity(db, {
      companyId: issue.companyId, actorType: actor.actorType, actorId: actor.actorId, agentId: actor.agentId, runId: actor.runId,
      action: "issue.smart_picture_added", entityType: "issue", entityId: issue.id,
      details: { documentId: smart.id, key: smart.key, attachmentId: attachment.id },
    });
    res.json({ ok: true });
  });

  router.post("/issues/:id/smarts", validate(newSmartOnTaskSchema), async (req, res) => {
    if (!(await open(req, res))) return;
    // Whoever may write a document on this task may make one: these checks, and the gate of conversations in app.ts.
    const issue = await getAccessibleResource(req, res, issuesSvc.getReadAccessContextById(String(req.params.id)), "Issue not found");
    if (!issue) return;
    if (!(await decideIssueAccess(access, req, issue, "issue:read")).allowed) {
      res.status(404).json({ error: "Issue not found" });
      return;
    }
    const title: string = req.body.title;
    const actor = getActorInfo(req);
    const { document } = await makeSmart(db, { issueId: issue.id, companyId: issue.companyId, title, userId: req.actor.userId! });
    const smart = { id: document.id, title: document.title, lockedAt: null, key: document.key, issueId: issue.id };
    await logActivity(db, {
      companyId: issue.companyId, actorType: actor.actorType, actorId: actor.actorId, agentId: actor.agentId, runId: actor.runId,
      action: "issue.document_created", entityType: "issue", entityId: issue.id,
      details: { key: smart.key, documentId: smart.id, title: smart.title, format: "markdown", revisionNumber: 1, smart: true },
    });
    res.status(201).json(await describe(req, { smart, issue }));
  });

  // Counters of the documents' process: how long saves take, how much memory it counts. No names, titles or ids.
  router.get("/instance/smarts/metrics", async (req, res) => {
    assertInstanceAdmin(req);
    const to = smarts.address();
    if (!to) return refuse(res, smarts.state() === "off" ? "smarts-off" : smarts.state() === "starting" ? "starting" : "failed");
    await passOn(to, "/metrics", res);
  });

  return router;
}
