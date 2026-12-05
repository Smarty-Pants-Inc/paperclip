import { Router, type RequestHandler } from "express";

const listQuery = `status displayStatus assigneeAgentId participantAgentId assigneeUserId touchedByUserId
inboxArchivedByUserId unreadForUserId includeReadState projectId workspaceId executionWorkspaceId parentId
parentIssueId descendantOf createdFromIssueId labelId originKind originKindPrefix originId includeRoutineExecutions
excludeRoutineExecutions includePluginOperations includeBlockedBy includeBlockedInboxAttention includeAgentCreatedTasks
includeParticipatedTasks includeLiveDescendantSummary hasPlanDocument q limit offset sortField sortDir afterId updatedSince
attention view ids parentIds oneChildPerParent inboxArchive`.split(/\s+/);

/** Exact route templates, shared by registration and the HTTP admission gate. */
export const BOARD_READ_ROUTES: Readonly<Record<string, readonly string[]>> = {
  "/companies/:companyId/issues": listQuery,
  "/companies/:companyId/issues/count": listQuery.filter(key => !["limit", "offset", "view"].includes(key)),
  "/companies/:companyId/issues/summaries": ["ids", "navigation"],
  "/issues/:id": ["view"],
  "/companies/:companyId/dashboard": [],
  "/companies/:companyId/sidebar-badges": [],
  "/companies/:companyId/search": ["q", "scope", "limit", "offset", "status", "displayStatus", "priority", "assigneeAgentId", "assigneeUserId", "projectId", "labelId", "updatedWithin", "updatedAfter", "sort"],
  "/companies/:companyId/heartbeat-runs": ["agentId", "limit", "summary", "latestFailuresOnly"],
};

const routes = Object.entries(BOARD_READ_ROUTES).map(([path, query]) => ({
  path, query: new Set(query),
  pattern: new RegExp(`^/api${path.replace(/:[^/]+/g, "[^/]+")}/?$`, "i"),
}));

export const boardReadAdmission: RequestHandler = (req, res, next) => {
  const route = routes.find(route => route.pattern.test(req.path));
  if (!route || !["GET", "HEAD"].includes(req.method) || req.headers.upgrade) {
    res.status(404).json({ error: "Not served by the board-read process" });
    return;
  }
  // Fail closed on new/compound query shapes, especially refresh and break-glass.
  if (Object.entries(req.query).some(([key, value]) => !route.query.has(key) || typeof value !== "string")
    || (route.path === "/issues/:id" && req.query.view !== undefined && req.query.view !== "core")
    || (route.path.endsWith("/issues") && req.query.view !== undefined && !["compact", "index", "rows"].includes(req.query.view as string))) {
    res.status(503).json({ error: "This query must be served by the full process" });
    return;
  }
  if (req.header("x-paperclip-cloud-tenant-token") || req.header("x-paperclip-run-id")) {
    res.status(503).json({ error: "This authentication must be served by the full process" });
    return;
  }
  next();
};

/** Reuse authorized handlers without registering their neighboring ingress. */
export function createBoardReadRouter(): Router {
  const router = Router();
  const get = router.get.bind(router);
  router.get = ((path: string, ...handlers: RequestHandler[]) => {
    if (Object.hasOwn(BOARD_READ_ROUTES, path)) get(path, ...handlers);
    return router;
  }) as Router["get"];
  for (const method of ["post", "put", "patch", "delete", "all"] as const) {
    router[method] = (() => router) as Router[typeof method];
  }
  return router;
}

/** Only method calls instantiate services; unused mutation dependencies stay inert. */
export function deferredReadService<T extends object>(factory: () => T): T {
  let service: T | undefined;
  return new Proxy({} as T, {
    get: (_target, key) => (...args: unknown[]) => {
      service ??= factory();
      const method = Reflect.get(service, key);
      if (typeof method !== "function") throw new Error("Expected a service method");
      return Reflect.apply(method, service, args);
    },
  });
}
