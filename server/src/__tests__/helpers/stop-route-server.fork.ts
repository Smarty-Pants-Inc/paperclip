// Fork: a second server of the same instance, as a process of its own: the board's Stop route on the same database, for one signed-in
// person. It prepares and runs nothing.
import type { AddressInfo } from "node:net";
import express from "express";
import { createDb } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { currentControllerBootId } from "../../services/controller-process-identity.js";
import { startCrossProcessWork } from "../../services/cross-process-work.js";
import { registerNativeCommandTopics } from "../../services/native-runtime/native-command-delivery.js";

process.once("message", async ({ database, companyId, userId }: { database: string; companyId: string; userId: string }) => {
  const db = createDb(database), app = express();
  // As index.ts does: without it a press hears of an acknowledgement only at its last look.
  registerNativeCommandTopics(db);
  await startCrossProcessWork(db, database, () => false);
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false } as never;
    next();
  });
  app.use("/api", agentRoutes(db));
  app.use(errorHandler);
  const server = app.listen(0, "127.0.0.1", () => process.send!({ port: (server.address() as AddressInfo).port, bootId: currentControllerBootId() }));
});
process.once("disconnect", () => process.exit(0));
