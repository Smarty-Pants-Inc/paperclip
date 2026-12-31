import { Router, type Request, type Response } from "express";
import type { Db } from "@paperclipai/db";
import { PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { sendAgentChatMessage } from "../services/agent-chat-messages.js";
import {
  PrimaryAgentLinkMessageRefusal,
  listPrimaryAgentLinksForAgent,
  sendPrimaryAgentLinkMessage,
} from "../services/primary-agent-link-messages.js";
import { assertCompanyAccess, markPrivateThreadAnswer } from "./authz.js";
import { readPrimaryAgentLinkAct, sendPrimaryAgentLinkAct } from "../services/primary-agent-link-acts.js";
import { PrimaryAgentLinkSenderRefusal } from "../services/primary-agent-link-sender.js";

export function agentChatMessageRoutes(db: Db) {
  const router = Router();
  router.post("/agents/me/chat/messages", async (req, res) => {
    if (req.actor.type !== "agent" || !req.actor.agentId || !req.actor.companyId || !req.actor.runId) {
      throw forbidden("An authenticated task run is required");
    }
    assertCompanyAccess(req, req.actor.companyId);
    const receipt = await sendAgentChatMessage(db, {
      companyId: req.actor.companyId, agentId: req.actor.agentId, runId: req.actor.runId, agentApiKeyId: req.actor.keyId,
      keyScope: req.actor.keyScope, onBehalfOfUserId: req.actor.onBehalfOfUserId,
      authorizingUserId: req.actor.authorizingUserId, source: req.actor.source,
    }, req.body);
    res.status(receipt!.replayed ? 200 : 201).json(receipt);
  });
  return router;
}

/**
 * A primary agent's own links to the same person's primary agents in other companies, and its messages and acts over them.
 * Only an agent on a live, task-bound run, for the run's one responsible person, whose primary agent it is now.
 */
export function agentPrimaryAgentLinkMessageRoutes(db: Db) {
  const router = Router();
  const actorOf = (req: Request) => {
    if (req.actor.type !== "agent" || !req.actor.agentId || !req.actor.companyId || !req.actor.runId) {
      throw new PrimaryAgentLinkMessageRefusal(403, "run_not_task_bound", "An authenticated task run is required");
    }
    assertCompanyAccess(req, req.actor.companyId);
    return {
      companyId: req.actor.companyId, agentId: req.actor.agentId, runId: req.actor.runId, agentApiKeyId: req.actor.keyId,
      keyScope: req.actor.keyScope, onBehalfOfUserId: req.actor.onBehalfOfUserId,
      authorizingUserId: req.actor.authorizingUserId, source: req.actor.source,
    };
  };
  const answer = (res: Response, error: unknown) => {
    if (!(error instanceof PrimaryAgentLinkMessageRefusal) && !(error instanceof PrimaryAgentLinkSenderRefusal)) throw error;
    res.status(error.status).json({ error: error.message, code: error.code });
  };
  // These answers tell of the person's private thread: an agent's client keeps no file of them.
  router.get("/agents/me/primary-agent-links", async (req, res) => {
    markPrivateThreadAnswer(req, res, { originKind: PRIMARY_AGENT_LINK_ORIGIN_KIND });
    try {
      res.json({ links: await listPrimaryAgentLinksForAgent(db, actorOf(req)) });
    } catch (error) {
      answer(res, error);
    }
  });
  router.post("/agents/me/primary-agent-links/:linkId/messages", async (req, res) => {
    markPrivateThreadAnswer(req, res, { originKind: PRIMARY_AGENT_LINK_ORIGIN_KIND });
    try {
      const { receipt, created } = await sendPrimaryAgentLinkMessage(db, actorOf(req), req.params.linkId as string, req.body);
      res.status(created ? 201 : 200).json(receipt);
    } catch (error) {
      answer(res, error);
    }
  });
  router.post("/agents/me/primary-agent-links/:linkId/acts", async (req, res) => {
    markPrivateThreadAnswer(req, res, { originKind: PRIMARY_AGENT_LINK_ORIGIN_KIND });
    try {
      const { receipt, created } = await sendPrimaryAgentLinkAct(db, actorOf(req), req.params.linkId as string, req.body);
      res.status(created ? 201 : 200).json(receipt);
    } catch (error) {
      answer(res, error);
    }
  });
  router.get("/agents/me/primary-agent-links/:linkId/acts/:actId", async (req, res) => {
    markPrivateThreadAnswer(req, res, { originKind: PRIMARY_AGENT_LINK_ORIGIN_KIND });
    try {
      res.json(await readPrimaryAgentLinkAct(db, actorOf(req), req.params.linkId as string, req.params.actId as string));
    } catch (error) {
      answer(res, error);
    }
  });
  return router;
}
