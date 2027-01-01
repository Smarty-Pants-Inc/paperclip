// A second HTTP process for the same test instance. It uses the first process's
// public origin, database, signing configuration, but not its timers.
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { createDb } from "@paperclipai/db";
import { createApp } from "../../app.js";
import { createDecisionWakeOriginAgent } from "../../services/decision-wakeup.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

const db = createDb(process.env.DATABASE_URL!);
const server = createServer();
server.listen(0, "127.0.0.1");
await once(server, "listening");
const port = (server.address() as AddressInfo).port;
const app = await createApp(db, {
  uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
  deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
  authPublicBaseUrl: process.env.PAPERCLIP_PUBLIC_URL!, managedPluginAutoInstall: [], serverMetricsEnabled: false,
  storageService: createStorageService(createLocalDiskStorageProvider(process.env.PAPERCLIP_HOME!)),
  primaryAgentLinkSessionMode: "refuse",
  decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(null) },
  resolveSession: async (req) => {
    const id = req.header("x-test-session-user");
    return id ? { session: { id: `session-${id}`, userId: id }, user: { id, name: "Admin", email: `${id}@example.test` } } as never : null;
  },
});
await app.locals.bundledPluginsStartup;
server.on("request", app);
process.once("disconnect", async () => {
  server.closeAllConnections();
  server.close();
  await app.locals.paperclipShutdown();
  await db.$client.end({ timeout: 5 });
  process.exit(0);
});
process.send!(`http://127.0.0.1:${port}`);
