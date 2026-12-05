import express from "express";
import type { Db } from "@paperclipai/db";
import type { Config } from "./config.js";
import type { BetterAuthSessionResult } from "./auth/better-auth.js";
import { boardReadAdmission } from "./board-read-policy.js";
import { actorMiddleware } from "./middleware/auth.js";
import { applyTrustProxy, parseTrustProxyEnv } from "./middleware/trust-proxy.js";
import { privateHostnameGuard, shouldEnablePrivateHostnameGuard } from "./middleware/private-hostname-guard.js";
import { httpLogger } from "./middleware/logger.js";
import { errorHandler } from "./middleware/error-handler.js";
import { authorizationReadScope } from "./services/authorization-read-scope.js";
import { dashboardRoutes } from "./routes/dashboard.js";
import { sidebarBadgeRoutes } from "./routes/sidebar-badges.js";
import { heartbeatRunListRoutes } from "./routes/heartbeat-run-list.js";
import { issueRoutes } from "./routes/issues.js";
import type { StorageService } from "./storage/types.js";

/** Never calls createApp: that factory starts workers before returning. */
export function createBoardReadApp(db: Db, config: Config, storage: StorageService,
  resolveSession?: (req: express.Request) => Promise<BetterAuthSessionResult | null>) {
  const app = express();
  app.locals.paperclipDb = db;
  applyTrustProxy(app, parseTrustProxyEnv(process.env.TRUST_PROXY));
  app.use(httpLogger);
  app.use(privateHostnameGuard({
    enabled: shouldEnablePrivateHostnameGuard(config),
    allowedHostnames: config.allowedHostnames,
    bindHost: config.host,
  }));
  // Before parsing, authentication, or router construction can admit work.
  app.use(boardReadAdmission);
  app.use(actorMiddleware(db, { deploymentMode: config.deploymentMode, boardReadOnly: true, resolveSession }));
  app.use((req, res, next) => {
    if (req.actor.type !== "board") {
      res.status(401).json({ error: "Board authentication required" });
      return;
    }
    next();
  });
  app.use(authorizationReadScope);
  app.use("/api", issueRoutes(db, storage, { boardReadOnly: true }));
  app.use("/api", dashboardRoutes(db));
  app.use("/api", sidebarBadgeRoutes(db));
  app.use("/api", heartbeatRunListRoutes(db));
  app.use((_req, res) => { res.status(404).json({ error: "Not served by the board-read process" }); });
  app.use(errorHandler);
  return app;
}
