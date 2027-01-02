import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express, { type Router } from "express";
import request from "supertest";
import { authUsers, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../../middleware/auth.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { boardAuthService } from "../../services/board-auth.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

export function issueApi(db: Db) {
  const storage = createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())));
  return issueRoutes(db, storage);
}

export function authenticatedHttp(db: Db, token: string, ...routers: Router[]) {
  const app = express();
  app.use(express.json());
  app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
  app.use("/api", ...routers);
  app.use(errorHandler);
  return request.agent(app).set("Authorization", `Bearer ${token}`);
}

export async function boardHttp(db: Db, userId: string, ...routers: Router[]) {
  await db.insert(authUsers).values({
    id: userId, name: "Board reader", email: `${userId}@example.test`, emailVerified: true,
    createdAt: new Date(), updatedAt: new Date(),
  });
  const { token } = await boardAuthService(db).createNamedBoardApiKey({ userId, name: "Board reader" });
  return authenticatedHttp(db, token, ...routers);
}
