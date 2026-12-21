import { connectionManagementGuard, connectionRequestActor, connectionRequestContext, connectionRequestUserId, aiLoginUserAction, filterConnectionManagementRows } from "./connection-management-authz.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { connectionManagementService } from "../services/connection-management.js";
import { validateAiApiKey } from "../services/ai-api-key-test.js";
export { validateAiApiKey } from "../services/ai-api-key-test.js";
import { supportsHostedGoogleAiLogin, supportsLocalAiLogin } from "../services/local-ai-login-policy.js";
import { localAiLoginService } from "../services/local-ai-login.js";
import { aiGatewaySignInService } from "../services/ai-gateway-sign-in.js";
import { z } from "zod";
import { Router, type Request } from "express";
import { and, eq, inArray, sql } from "drizzle-orm";
import {
  type Db,
  adapterAuthSessions,
  heartbeatRuns,
  toolConnections,
  connectionGrants,
  agents,
} from "@paperclipai/db";
import {
  createAiConnectionSchema,
  aiConnectionMetadataSchema,
  updateAiConnectionSettingsSchema,
  aiConnectionLoginIntentSchema,
  localAiConnectionSchema,
  localAiLoginStartSchema,
  localAiLoginCodeSchema,
  submitLocalAiLoginCodeSchema,
  aiGatewaySignInStartSchema,
  aiGatewaySignInCodeSchema,
  isAiConnectionCompatible,
  type AiConnectionLoginIntent,
  type AiProvider,
  type AiConnectionBinding,
  type AiConnectionList,
  aiConnectionPoolConfigSchema,
} from "@paperclipai/shared";
import { assertBoard, assertBoardOrAgent, assertCompanyAccess, getActorInfo } from "./authz.js";
import { forbidden, notFound, unprocessable } from "../errors.js";
import { accessService } from "../services/access.js";
import { logActivity } from "../services/activity-log.js";
import { logger } from "../middleware/logger.js";
import { releaseProviderLimitWaits } from "../services/heartbeat/provider-limit-wait.js";
import { aiConnectionRouterService } from "../services/ai-connection-router.js";
import { aiProviderPluginService } from "../services/ai-provider-plugin.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { agyAccountStatus, assignedAgyAccount, listAgyAccounts, setAgyCreditsOff } from "../services/agy-login-accounts.js";
import { agyAssignments } from "../services/agy-sign-in.js";
import { assertCompanyAiBillingPolicyAllowsConnection } from "../services/ai-billing-policy.js";
import { validate } from "../middleware/validate.js";
import { probeCopilotConnection } from "../services/copilot-connection-probe.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";

/** Agent API calls inherit authenticated run identity, never the agent's own ID. */
export function responsibleUserForAiRequest(req: Request): string | null {
  return req.actor.type === "agent"
    ? req.actor.onBehalfOfUserId ?? null
    : getActorInfo(req).actorId;
}

export async function canManageAiConnections(db: Db, req: Request, companyId: string): Promise<boolean> {
  const memberships = req.actor.type === "agent" ? req.actor.onBehalfOfMemberships : req.actor.memberships;
  if (memberships?.some(m => m.companyId === companyId && m.status === "active" && m.membershipRole === "viewer")) return false;
  return (await connectionManagementService(db).capability(req.actor, "connections:configure", {
    type: "connection_management", companyId, purpose: "ai", operation: "manage",
  }, { mutation: false, readContext: connectionRequestContext(req) })).allowed;
}

export async function assertAiConnectionCreateAccess(
  db: Db,
  req: Request,
  companyId: string,
  input: Pick<
    AiConnectionLoginIntent,
    "ownership" | "allAgents" | "agentIds" | "connectionId"
  >,
) {
  assertBoardOrAgent(req);
  assertCompanyAccess(req, companyId);
  const actor = getActorInfo(req);
  const userId = responsibleUserForAiRequest(req);
  if (!userId) throw forbidden("A responsible user is required");
  if (input.connectionId) {
    const [grant] = await db
      .select({
        owner: connectionGrants.subjectUserId,
        creator: toolConnections.createdByUserId,
        config: toolConnections.config,
      })
      .from(connectionGrants)
      .innerJoin(
        toolConnections,
        eq(toolConnections.id, connectionGrants.connectionId),
      )
      .where(
        and(
          eq(toolConnections.id, input.connectionId),
          eq(toolConnections.companyId, companyId),
          eq(toolConnections.connectionPurpose, "ai"),
        ),
      )
      .limit(1);
    if (!grant || (grant.owner ?? grant.creator) !== userId)
      throw forbidden(
        "Only the account owner can reconnect this AI connection",
      );
    if (aiConnectionMetadataSchema.safeParse(grant.config.ai).data?.agyOsUser) {
      throw unprocessable("Renew this sign-in directly with agy on its execution host.");
    }
  }
  const membership = (req.actor.type === "agent" ? req.actor.onBehalfOfMemberships : req.actor.memberships)?.find(
    (m) => m.companyId === companyId && m.status === "active",
  );
  const manager = await canManageAiConnections(db, req, companyId);
  if (
    !input.connectionId &&
    !manager &&
    (input.ownership === "shared" || input.allAgents)
  )
    throw forbidden(
      "A connection manager must authorize company-shared access",
    );
  if (!input.connectionId && !manager && input.agentIds.length) {
    for (const id of input.agentIds) {
      if (
        !(
          await accessService(db).decide({
            actor: req.actor,
            action: "agent_config:update",
            resource: { type: "agent", companyId, agentId: id },
          })
        ).allowed
      )
        throw forbidden("You cannot configure this agent");
    }
  }
  if (membership?.membershipRole === "viewer")
    throw forbidden("Viewers cannot create AI connections");
  return userId;
}

/** Installation is a connection/profile change, bounded by the creator's existing authority. */
export async function canInstallSharedAiConnectionForNewAgent(
  db: Db, req: Request, companyId: string, binding: AiConnectionBinding,
): Promise<boolean> {
  if (binding.mode !== "shared" || (req.actor.type === "agent" && (!req.actor.agentId || !req.actor.companyId))) return false;
  assertCompanyAccess(req, companyId);
  if (req.actor.type === "board") {
    const member = req.actor.memberships?.find(m => m.companyId === companyId && m.status === "active");
    if (member?.membershipRole === "viewer") return false;
    const userId = getActorInfo(req).actorId;
    const [connection] = await db.select({ creator: toolConnections.createdByUserId }).from(toolConnections).where(and(
      eq(toolConnections.companyId, companyId), eq(toolConnections.id, binding.connectionId), eq(toolConnections.connectionPurpose, "ai"),
    ));
    return Boolean(connection && (req.actor.source === "local_implicit" || req.actor.isInstanceAdmin || connection.creator === userId ||
      await accessService(db).hasPermission(companyId, "user", userId, "tools:manage_connections")));
  }
  const resource = { type: "connection_management" as const, companyId, connectionId: binding.connectionId,
    purpose: "ai" as const, operation: "ai_binding.install" };
  const management = connectionManagementService(db);
  return (await management.capability(req.actor, "connections:configure", resource)).allowed &&
    (await management.capability(req.actor, "connections:profiles", resource)).allowed;
}


export function aiConnectionRoutes(db: Db, options: Parameters<typeof supportsLocalAiLogin>[0] & { pluginWorkerManager?: PluginWorkerManager } = {}) {
  const localLoginAvailable = () => supportsLocalAiLogin(options);
  const hostedGoogleLoginAvailable = () => supportsHostedGoogleAiLogin(options);
  function assertLocalLoginAvailable(provider?: AiConnectionLoginIntent["provider"]) {
    if (provider === "google" ? (hostedGoogleLoginAvailable() || localLoginAvailable()) : localLoginAvailable()) return;
    throw unprocessable("Server-host subscription sign-in is unavailable on this hosted instance. Choose a supported sign-in environment or use an API key.");
  }
  const router = Router();
  const managementGuard = connectionManagementGuard(db, "ai");
  const service = aiConnectionService(db);
  const localLogin = localAiLoginService(db);
  const gatewaySignIn = aiGatewaySignInService(db);
  const pools = aiConnectionRouterService(db);
  const pluginProviders = aiProviderPluginService(db, options.pluginWorkerManager);

  async function agyManager(req: Request) {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    const userId = getActorInfo(req).actorId;
    if (!await service.membership(companyId, userId) || !await canManageAiConnections(db, req, companyId)) {
      throw forbidden("A connection manager must authorize this Gemini account.");
    }
    return { companyId, userId };
  }
  router.get("/companies/:companyId/ai-connections/agy", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/agy"), async (req, res) => {
    const { companyId, userId } = await agyManager(req);
    res.setHeader("Cache-Control", "no-store");
    res.json(await listAgyAccounts(db, companyId, userId));
  });
  router.get("/companies/:companyId/ai-connections/:connectionId/agy/status", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/:connectionId/agy/status"), async (req, res) => {
    const { companyId, userId } = await agyManager(req);
    const account = await assignedAgyAccount(db, companyId, userId, req.params.connectionId as string);
    res.setHeader("Cache-Control", "no-store");
    res.json(await agyAccountStatus(db, companyId, account));
  });
  router.post("/companies/:companyId/ai-connections/:connectionId/agy/credits-off", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/:connectionId/agy/credits-off"), async (req, res) => {
    const { companyId, userId } = await agyManager(req);
    const connectionId = req.params.connectionId as string;
    const account = await assignedAgyAccount(db, companyId, userId, connectionId);
    const result = await setAgyCreditsOff(db, account, {
      companyId, ...connectionRequestActor(req), entityType: "tool_connection", entityId: connectionId,
    });
    res.setHeader("Cache-Control", "no-store");
    res.json(result);
  });
  router.get("/companies/:companyId/ai-connection-pools", managementGuard("connections:read", "GET /companies/:companyId/ai-connection-pools", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req); assertCompanyAccess(req, companyId);
    if (!(await canManageAiConnections(db, req, companyId))) throw forbidden("Manage connections permission is required");
    res.setHeader("Cache-Control", "no-store");
    res.json(await filterConnectionManagementRows(db, req, "connections:read", await pools.list(companyId), pool => ({ connectionId: pool.id })));
  });
  router.get("/companies/:companyId/ai-connection-pools/:poolId/inspection", managementGuard("connections:read", "GET /companies/:companyId/ai-connection-pools/:poolId/inspection", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req); assertCompanyAccess(req, companyId);
    if (!(await canManageAiConnections(db, req, companyId))) throw forbidden("Manage connections permission is required");
    res.setHeader("Cache-Control", "no-store");
    res.json(await pools.inspect(companyId, z.string().uuid().parse(req.params.poolId), responsibleUserForAiRequest(req)!));
  });
  router.post("/companies/:companyId/ai-connection-pools", managementGuard("connections:configure", "POST /companies/:companyId/ai-connection-pools", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req); assertCompanyAccess(req, companyId);
    if (!(await canManageAiConnections(db, req, companyId))) throw forbidden("Manage connections permission is required");
    const body = z.object({ pluginKey: z.string().min(1).max(160), id: z.string().uuid().optional(), expectedRevision: z.number().int().positive().optional(), config: aiConnectionPoolConfigSchema }).strict().parse(req.body);
    res.json(await pools.save(body.pluginKey, { ...body, companyId }, responsibleUserForAiRequest(req)!, connectionRequestContext(req)));
  });
  router.delete("/companies/:companyId/ai-connection-pools/:poolId", managementGuard("connections:configure", "DELETE /companies/:companyId/ai-connection-pools/:poolId", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req); assertCompanyAccess(req, companyId);
    if (!(await canManageAiConnections(db, req, companyId))) throw forbidden("Manage connections permission is required");
    const poolId = z.string().uuid().parse(req.params.poolId);
    const { expectedRevision } = z.object({ expectedRevision: z.number().int().positive() }).strict().parse(req.body);
    res.json(await pools.remove(companyId, poolId, expectedRevision, responsibleUserForAiRequest(req)!, connectionRequestContext(req)));
  });
  router.post("/companies/:companyId/ai-connections/local/attempts", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/local/attempts", { personal: true }), validate(localAiLoginStartSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const { restart, ...intent } = localAiLoginStartSchema.parse(req.body);
    assertLocalLoginAvailable(intent.provider);
    const userId = await assertAiConnectionCreateAccess(db, req, companyId, intent);
    res.setHeader("Cache-Control", "no-store");
    const attempt = await localLogin.start(companyId, userId, intent, restart, connectionRequestContext(req));
    res.status(201).json({ ...attempt, ...await aiLoginUserAction(db, req, companyId, attempt.sessionId) });
  });
  router.post("/companies/:companyId/ai-connections/local/check", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/local/check", { personal: true }), validate(localAiConnectionSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const { localSessionId, ...intent } = localAiConnectionSchema.parse(req.body);
    assertLocalLoginAvailable(intent.provider);
    const userId = await assertAiConnectionCreateAccess(db, req, companyId, intent);
    res.setHeader("Cache-Control", "no-store");
    res.json(await localLogin.check(companyId, userId, intent, localSessionId));
  });
  router.delete("/companies/:companyId/ai-connections/local/attempts/:sessionId", managementGuard("connections:configure", "DELETE /companies/:companyId/ai-connections/local/attempts/:sessionId", { personal: true }), async (req, res) => {
    assertBoardOrAgent(req);
    assertCompanyAccess(req, req.params.companyId as string);
    const id = z.string().uuid().parse(req.params.sessionId);
    await localLogin.cancel(req.params.companyId as string, responsibleUserForAiRequest(req)!, id, connectionRequestContext(req));
    res.json({ ok: true });
  });
  router.post("/companies/:companyId/ai-connections/local/attempts/:sessionId/code", validate(submitLocalAiLoginCodeSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    res.setHeader("Cache-Control", "no-store");
    assertBoard(req);
    assertCompanyAccess(req, companyId);
    if (!localLoginAvailable() && !hostedGoogleLoginAvailable()) {
      throw unprocessable("Server-host subscription sign-in is unavailable on this hosted instance. Choose a supported sign-in environment or use an API key.");
    }
    const id = z.string().uuid().parse(req.params.sessionId);
    await localLogin.submitCode(companyId, getActorInfo(req).actorId, id, localAiLoginCodeSchema.parse(req.body.browserCode), {
      allowLocalProviders: localLoginAvailable(),
      allowHostedGoogle: hostedGoogleLoginAvailable(),
    });
    res.json({ ok: true });
  });
  function gatewayAudit(req: Request) {
    const context = connectionRequestContext(req);
    if (context) return context.audit;
    const info = getActorInfo(req);
    return {
      actorType: info.actorType,
      actorId: info.actorId,
      agentId: info.agentId,
      runId: info.runId,
      agentApiKeyId: info.agentApiKeyId,
    };
  }
  function gatewayUser(req: Request): string {
    const userId = responsibleUserForAiRequest(req);
    if (!userId) throw forbidden("A responsible user is required");
    return userId;
  }
  function gatewayBoardOnly(req: Request): void {
    assertBoardOrAgent(req);
    if (req.actor.type === "agent") {
      throw forbidden("Gateway sign-in is available only in the browser.");
    }
  }
  router.get("/companies/:companyId/ai-connections/gateway/availability", managementGuard("connections:configure", "GET /companies/:companyId/ai-connections/gateway/availability", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req);
    assertCompanyAccess(req, companyId);
    res.setHeader("Cache-Control", "no-store");
    res.json(gatewaySignIn.availability());
  });
  router.post("/companies/:companyId/ai-connections/gateway/attempts", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/gateway/attempts", { personal: true }), validate(aiGatewaySignInStartSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    gatewayBoardOnly(req);
    assertCompanyAccess(req, companyId);
    const userId = gatewayUser(req);
    const body = aiGatewaySignInStartSchema.parse(req.body);
    res.setHeader("Cache-Control", "no-store");
    res.status(201).json(await gatewaySignIn.start({
      companyId,
      userId,
      provider: body.provider,
      account: body.account,
      audit: gatewayAudit(req),
    }));
  });
  router.post("/companies/:companyId/ai-connections/gateway/attempts/:sessionId/code", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/gateway/attempts/:sessionId/code", { personal: true }), validate(aiGatewaySignInCodeSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    gatewayBoardOnly(req);
    assertCompanyAccess(req, companyId);
    const userId = gatewayUser(req);
    const body = aiGatewaySignInCodeSchema.parse(req.body);
    res.setHeader("Cache-Control", "no-store");
    await gatewaySignIn.submitCode({
      companyId,
      userId,
      sessionId: String(req.params.sessionId),
      code: body.code,
      audit: gatewayAudit(req),
    });
    res.status(202).json({ ok: true });
  });
  router.get("/companies/:companyId/ai-connections/gateway/attempts/:sessionId", managementGuard("connections:configure", "GET /companies/:companyId/ai-connections/gateway/attempts/:sessionId", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    gatewayBoardOnly(req);
    assertCompanyAccess(req, companyId);
    const userId = gatewayUser(req);
    res.setHeader("Cache-Control", "no-store");
    res.json(await gatewaySignIn.status({
      companyId,
      userId,
      sessionId: String(req.params.sessionId),
      audit: gatewayAudit(req),
    }));
  });
  router.delete("/companies/:companyId/ai-connections/gateway/attempts/:sessionId", managementGuard("connections:configure", "DELETE /companies/:companyId/ai-connections/gateway/attempts/:sessionId", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req);
    assertCompanyAccess(req, companyId);
    const userId = gatewayUser(req);
    res.setHeader("Cache-Control", "no-store");
    res.json(await gatewaySignIn.cancel({
      companyId,
      userId,
      sessionId: String(req.params.sessionId),
      audit: gatewayAudit(req),
    }));
  });
  router.get("/companies/:companyId/ai-connections", managementGuard("connections:read", "GET /companies/:companyId/ai-connections", { personal: true }), async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoardOrAgent(req);
    assertCompanyAccess(req, companyId);
    const currentUserId = responsibleUserForAiRequest(req)!;
    res.setHeader("Cache-Control", "no-store");
    const agentId = req.query.agentId;
    if (agentId !== undefined && !z.string().uuid().safeParse(agentId).success)
      throw unprocessable("Invalid agent ID");
    const viewer = (req.actor.type === "agent" ? req.actor.onBehalfOfMemberships : req.actor.memberships)
      ?.some(m => m.companyId === companyId && m.membershipRole === "viewer");
    const management = connectionManagementService(db);
    const context = connectionRequestContext(req);
    const [accounts, selectablePools, personalDefaultCapability, listedPluginProviders, canManageConnections] = await withFreshAuthorizationReads(async () => {
      const rawAccountsPromise = service.list(
        companyId, currentUserId, agentId as string | undefined,
      );
      const canManagePromise = canManageAiConnections(db, req, companyId);
      const personalDefaultPromise = req.actor.type === "board"
        ? viewer
          ? Promise.resolve(false)
          : canManagePromise.then((canManage) =>
              canManage
                ? true
                : management.capability(req.actor, "connections:configure", {
                    type: "connection_management", companyId, purpose: "ai", selfServiceUserId: currentUserId,
                    operation: "PUT /companies/:companyId/ai-connections/default", readOnly: false,
                  }, { mutation: false, readContext: context }).then(decision => decision.allowed),
            )
        : Promise.resolve(undefined);
      return Promise.all([
        rawAccountsPromise.then(rawAccounts =>
          filterConnectionManagementRows(db, req, "connections:read", rawAccounts, account => ({ connectionId: account.id })),
        ),
        pools.selectable(companyId, currentUserId, rawAccountsPromise)
          .then(rows => filterConnectionManagementRows(db, req, "connections:read", rows, pool => ({ connectionId: pool.id }))),
        personalDefaultPromise,
        pluginProviders.listProviders({
          companyId,
          userId: currentUserId,
          agentId: agentId as string | undefined,
        }).then(async (providers) => {
          const withManaged = providers.filter((provider) => Boolean(provider.managedConnection));
          if (withManaged.length === 0) return providers;
          const allowedManaged = await filterConnectionManagementRows(
            db,
            req,
            "connections:read",
            withManaged,
            (provider) => ({ connectionId: provider.managedConnection!.connectionId }),
          );
          const allowedPluginKeys = new Set(allowedManaged.map((provider) => provider.pluginKey));
          return providers.map((provider) =>
            provider.managedConnection && !allowedPluginKeys.has(provider.pluginKey)
              ? { ...provider, managedConnection: undefined }
              : provider,
          );
        }),
        canManagePromise,
      ]);
    });
    const connections = accounts.map(account => ({
      ...account,
      ...(personalDefaultCapability === undefined ? {} : {
        canSetDefault: personalDefaultCapability && account.ownership === "personal" && account.ownerUserId === currentUserId && !account.routing,
      }),
    }));
    res.json({
      currentUserId,
      pools: selectablePools,
      pluginProviders: listedPluginProviders,
      canManageConnections,
      connections,
    } satisfies AiConnectionList);
  });
  router.get(
    "/companies/:companyId/ai-connections/:connectionId/usage", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/:connectionId/usage", { personal: true }),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      const connectionId = z.string().uuid().safeParse(req.params.connectionId);
      const grantId = z.string().uuid().optional().safeParse(req.query.grantId);
      if (!connectionId.success || !grantId.success) throw unprocessable("Invalid connection or grant ID");
      res.setHeader("Cache-Control", "no-store");
      res.json(await service.probeUsage(companyId, responsibleUserForAiRequest(req)!, connectionId.data, grantId.data));
    },
  );
  router.get(
    "/companies/:companyId/ai-connections/:connectionId/identity", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/:connectionId/identity", { personal: true }),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      const connectionId = z.string().uuid().safeParse(req.params.connectionId);
      const grantId = z.string().uuid().optional().safeParse(req.query.grantId);
      if (!connectionId.success || !grantId.success) throw unprocessable("Invalid connection or grant ID");
      res.setHeader("Cache-Control", "no-store");
      const actor = getActorInfo(req);
      res.json(await service.accountIdentity(companyId, responsibleUserForAiRequest(req)!, connectionId.data, grantId.data, {
        actorType: actor.actorType, actorId: actor.actorId, heartbeatRunId: actor.runId,
      }));
    },
  );
  router.get(
    "/companies/:companyId/ai-connections/:connectionId/active-runs", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/:connectionId/active-runs", { personal: true }),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      if (!z.string().uuid().safeParse(req.params.connectionId).success)
        throw unprocessable("Invalid connection ID");
      const [connection] = await db
        .select()
        .from(toolConnections)
        .where(
          and(
            eq(toolConnections.companyId, companyId),
            eq(toolConnections.id, req.params.connectionId as string),
            eq(toolConnections.connectionPurpose, "ai"),
          ),
        );
      if (!connection || !(await service.list(companyId, responsibleUserForAiRequest(req)!)).some(account => account.id === connection.id))
        throw notFound("AI connection not found");
      res.setHeader("Cache-Control", "no-store");
      res.json(
        await db
          .select({
            id: heartbeatRuns.id,
            agentId: agents.id,
            agentName: agents.name,
            status: heartbeatRuns.status,
          })
          .from(heartbeatRuns)
          .innerJoin(agents, eq(agents.id, heartbeatRuns.agentId))
          .where(
            and(
              eq(heartbeatRuns.companyId, companyId),
              inArray(heartbeatRuns.status, ["queued", "running"]),
              sql`${heartbeatRuns.contextSnapshot}->'aiConnection'->>'connectionId' = ${connection.id}`,
            ),
          ),
      );
    },
  );
  router.post(
    "/companies/:companyId/ai-connections", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections", { personal: true }),
    validate(createAiConnectionSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      const input = createAiConnectionSchema.parse(req.body);
      const userId = await assertAiConnectionCreateAccess(
        db,
        req,
        companyId,
        input,
      );
      if (input.agyOsUser) {
        // The board selects an assignment; it need not know the host's executable path.
        if (req.actor.type === "board" && input.agyEnvironmentId && input.agyPath === undefined) {
          const seat = agyAssignments().find(row => row.companyId === companyId && row.agentId === input.agentIds[0]
            && row.agyEnvironmentId === input.agyEnvironmentId && row.agyOsUser === input.agyOsUser);
          if (seat?.agyPath) input.agyPath = seat.agyPath;
        }
        const result = await service.save(companyId, userId, createAiConnectionSchema.parse(input), "", undefined, new Date(), connectionRequestContext(req));
        res.status(201).json(result);
        return;
      }
      if (input.method !== "api_key")
        throw unprocessable(
          "Use the existing provider sign-in flow to connect a subscription",
        );
      await assertCompanyAiBillingPolicyAllowsConnection(db, companyId, {
        method: input.method,
        provider: input.provider,
        routing: input.routing,
      });
      const attemptStartedAt = new Date();
      let effectiveInput = input;
      if (input.routing?.kind === "plugin") {
        const resolved = await pluginProviders.resolveProviderForCreate(input.routing.pluginKey!);
        if (input.routing.protocol !== resolved.descriptor.protocol) {
          throw unprocessable(`The ${resolved.descriptor.name} provider requires the ${resolved.descriptor.protocol} protocol.`);
        }
        effectiveInput = {
          ...input,
          routing: {
            kind: "plugin",
            pluginKey: resolved.plugin.pluginKey,
            protocol: resolved.descriptor.protocol,
            auth: "bearer",
            ...(resolved.descriptor.harnesses ? { harnesses: resolved.descriptor.harnesses } : {}),
            models: resolved.catalog.models.map((model) => ({ id: model.id, label: model.label })),
          },
        };
      } else if (input.provider === "github") {
        if (!input.apiKey?.startsWith("github_pat_")) throw unprocessable("Use a personal fine-grained token with Copilot Requests permission.", { code: "COPILOT_AUTH_REQUIRED" });
        await probeCopilotConnection(db, companyId, input.apiKey, input.environmentId, undefined, { pluginWorkerManager: options.pluginWorkerManager });
      } else if (input.routing?.kind === "boundless") {
        await validateAiApiKey("boundless", input.apiKey!, undefined, { region: input.routing.region });
      } else if (!input.routing || input.routing.kind === "openrouter") await validateAiApiKey(input.provider, input.apiKey!);
      const result = await service.save(
        companyId,
        userId,
        effectiveInput,
        effectiveInput.apiKey ?? "",
        undefined,
        attemptStartedAt,
        connectionRequestContext(req),
      );
      res.status(201).json(result);
    },
  );
  router.post(
    "/companies/:companyId/ai-connections/local", managementGuard("connections:configure", "POST /companies/:companyId/ai-connections/local", { personal: true }),
    validate(localAiConnectionSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      const { localSessionId, ...input } = localAiConnectionSchema.parse(req.body);
      assertLocalLoginAvailable(input.provider);
      const userId = await assertAiConnectionCreateAccess(db, req, companyId, input);
      res.setHeader("Cache-Control", "no-store");
      if (!localSessionId) throw unprocessable(input.provider === "xai"
        ? "Start local sign-in for this connection before connecting."
        : "Start browser sign-in for this connection before connecting.");
      res.status(201).json(await localLogin.complete(companyId, userId, localSessionId, input, connectionRequestContext(req)));
    },
  );
  router.put(
    "/companies/:companyId/ai-connections/default", managementGuard("connections:configure", "PUT /companies/:companyId/ai-connections/default", { personal: true }),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      const userId = responsibleUserForAiRequest(req)!;
      if (
        (req.actor.type === "agent" ? req.actor.onBehalfOfMemberships : req.actor.memberships)?.some(
          (m) => m.companyId === companyId && m.membershipRole === "viewer",
        )
      )
        throw forbidden("Viewers cannot change defaults");
      if (!z.string().uuid().safeParse(req.body.grantId).success)
        throw unprocessable("Choose a personal connection");
      const { previousGrantId } = await service.setDefault(companyId, userId, req.body.grantId);
      await logActivity(db, {
        companyId,
        ...connectionRequestActor(req),
        action: "ai_connection.default_changed",
        entityType: "connection_grant",
        entityId: req.body.grantId,
      });
      if (previousGrantId && previousGrantId !== req.body.grantId) {
        // Work held for a limit on the previous default rechecks against the
        // new one. A failed release leaves the saved recheck, never the default.
        await releaseProviderLimitWaits(db, {
          companyId, reason: "ai_connection_changed", grantIds: [previousGrantId],
          actor: { actorType: "user", actorId: userId },
        }).catch((err: unknown) => logger.warn({ err, companyId }, "failed to release usage waits after a default change"));
      }
      res.json({ ok: true });
    },
  );
  router.patch(
    "/companies/:companyId/ai-connections/:connectionId/settings",
    managementGuard("connections:configure", "PATCH /companies/:companyId/ai-connections/:connectionId/settings", { personal: true }),
    validate(updateAiConnectionSettingsSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      const connectionId = req.params.connectionId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      const userId = responsibleUserForAiRequest(req);
      if (!userId) throw forbidden("A responsible user is required");
      if (
        (req.actor.type === "agent" ? req.actor.onBehalfOfMemberships : req.actor.memberships)?.some(
          (m) => m.companyId === companyId && m.membershipRole === "viewer",
        )
      ) {
        throw forbidden("Viewers cannot update connection settings");
      }
      const input = updateAiConnectionSettingsSchema.parse(req.body);
      const canManageShared = await canManageAiConnections(db, req, companyId);
      const updated = await service.updateSettings(companyId, userId, connectionId, input, { canManageShared });
      await logActivity(db, {
        companyId,
        ...connectionRequestActor(req),
        action: "ai_connection.settings_updated",
        entityType: "tool_connection",
        entityId: connectionId,
        details: { usePaidCredits: updated.usePaidCredits },
      });
      if (updated.usePaidCredits && updated.grantIds.length > 0) {
        await releaseProviderLimitWaits(db, {
          companyId,
          reason: "ai_connection_changed",
          grantIds: updated.grantIds,
          actor: { actorType: "user", actorId: userId },
        }).catch((err: unknown) => logger.warn({ err, companyId, connectionId }, "failed to release usage waits after enabling paid credits"));
      }
      res.json({ ok: true, usePaidCredits: updated.usePaidCredits });
    },
  );
  router.get("/companies/:companyId/ai-connections/login/:sessionId/setup", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/login/:sessionId/setup", { personal: true }), async (req, res) => {
    const [session] = await db.select().from(adapterAuthSessions).where(and(
      eq(adapterAuthSessions.companyId, req.params.companyId as string),
      eq(adapterAuthSessions.publicSessionId, req.params.sessionId as string),
      eq(adapterAuthSessions.startedByUserId, responsibleUserForAiRequest(req)!),
    ));
    if (!session?.aiConnection || !session.expiresAt || session.expiresAt.getTime() <= Date.now() ||
        ["cancelled", "failed", "timed_out"].includes(session.status)) throw notFound("Saved sign-in is no longer available");
    res.setHeader("Cache-Control", "no-store");
    res.json({ sessionId: session.publicSessionId, intent: session.aiConnection, environmentId: session.environmentId,
      status: session.status, connectionId: session.connectionId, grantId: session.connectionGrantId });
  });
  router.get(
    "/companies/:companyId/ai-connections/login/:sessionId", managementGuard("connections:read", "GET /companies/:companyId/ai-connections/login/:sessionId", { personal: true }),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertBoardOrAgent(req);
      assertCompanyAccess(req, companyId);
      const [session] = await db
        .select({
          connectionId: adapterAuthSessions.connectionId,
          grantId: adapterAuthSessions.connectionGrantId,
        })
        .from(adapterAuthSessions)
        .where(
          and(
            eq(adapterAuthSessions.companyId, companyId),
            eq(adapterAuthSessions.startedByUserId, responsibleUserForAiRequest(req)!),
            eq(
              adapterAuthSessions.publicSessionId,
              req.params.sessionId as string,
            ),
          ),
        );
      if (!session?.connectionId)
        throw notFound("The login has not saved a connection");
      res.setHeader("Cache-Control", "no-store");
      res.json(session);
    },
  );
  return router;
}
