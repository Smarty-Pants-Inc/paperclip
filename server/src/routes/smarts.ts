import { Router, type Request } from "express";
import type { Db } from "@paperclipai/db";
import { createSmartSchema, isUuidLike, listSmartsQuerySchema, type CreateSmart } from "@paperclipai/shared";
import { conflict, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { issueReadSqlCondition } from "../services/authorization.js";
import { accessService, instanceSettingsService, logActivity, projectService } from "../services/index.js";
import { assertNotSupportSession, isCloudSupportSession } from "../services/cloud-support-session.js";
import { smartsService } from "../services/smarts.js";
import { assertBoard, assertCompanyAccess, getActorInfo } from "./authz.js";

/**
 * The Smarts page (experimental `enableSmarts`): a person's list of the documents they may open, one address for each,
 * and New. Agents read and write documents through their tasks, as before.
 */
export function smartsRoutes(db: Db, { people }: { people: boolean }) {
  const router = Router();
  const access = accessService(db);
  const projects = projectService(db);
  const settings = instanceSettingsService(db);

  async function openFor(req: Request) {
    const companyId = req.params.companyId as string;
    assertBoard(req);
    assertCompanyAccess(req, companyId);
    if ((await settings.getExperimental()).enableSmarts !== true) {
      throw notFound("Smarts are off on this server", { code: "smarts_disabled" });
    }
    // The editor opens for people who sign in, and not for a support session.
    const svc = smartsService(db, { people: people && !isCloudSupportSession(req.actor) });
    return { companyId, svc, readCondition: await issueReadSqlCondition(db, req.actor) };
  }

  router.get("/companies/:companyId/smarts", async (req, res) => {
    const { companyId, svc, readCondition } = await openFor(req);
    res.json(await svc.list(companyId, listSmartsQuerySchema.parse(req.query), readCondition));
  });

  router.get("/companies/:companyId/smarts/:documentId", async (req, res) => {
    const { companyId, svc, readCondition } = await openFor(req);
    const documentId = req.params.documentId as string;
    const smart = isUuidLike(documentId) ? await svc.get(companyId, documentId.toLowerCase(), readCondition) : null;
    if (!smart) throw notFound("Smart not found");
    res.json(smart);
  });

  router.post("/companies/:companyId/smarts", validate(createSmartSchema), async (req, res) => {
    const { companyId, svc, readCondition } = await openFor(req);
    // Nobody could open it: the editor refuses both.
    assertNotSupportSession(req.actor);
    if (!people) throw conflict("Smarts need people who sign in, and nobody signs in on this server.", { code: "smarts_need_sign_in" });
    const input = req.body as CreateSmart;
    let projectId: string | null = null;
    if (input.projectId) {
      const project = await projects.getById(input.projectId);
      const allowed = project?.companyId === companyId && (await access.decide({
        actor: req.actor, action: "project:read", resource: { type: "project", companyId, projectId: project.id },
      })).allowed;
      if (!allowed) throw notFound("Project not found");
      projectId = project.id;
    }
    const actor = getActorInfo(req);
    const { issueId, document } = await svc.create(companyId, { title: input.title, projectId }, req.actor.userId ?? null, readCondition);
    await logActivity(db, {
      companyId,
      actorType: actor.actorType,
      actorId: actor.actorId,
      agentId: actor.agentId,
      runId: actor.runId,
      agentApiKeyId: actor.agentApiKeyId,
      action: "issue.document_created",
      entityType: "issue",
      entityId: issueId,
      details: { key: document.key, documentId: document.id, title: document.title, format: document.format,
        revisionNumber: document.latestRevisionNumber, smart: true },
    });
    const smart = await svc.get(companyId, document.id, readCondition);
    if (!smart) throw notFound("Smart not found");
    res.status(201).json(smart);
  });

  return router;
}
