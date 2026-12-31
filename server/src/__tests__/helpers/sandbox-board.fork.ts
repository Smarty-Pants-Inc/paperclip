// The same board actions in either of the two controller processes. No Paperclip instance or live session.
import express from "express";
import request from "supertest";
import type { Db } from "@paperclipai/db";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { getStorageService } from "../../storage/index.js";

export function sandboxBoard(db: Db, pluginWorkerManager: PluginWorkerManager,
  task: { companyId: string; issueId: string; owner: string }) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", source: "session", userId: task.owner, companyIds: [task.companyId] };
    next();
  });
  app.use("/api", issueRoutes(db, getStorageService(), { pluginWorkerManager }));
  app.use(errorHandler);
  const path = `/api/issues/${task.issueId}`;
  return {
    issue: () => request(app).get(path).expect(200),
    comments: () => request(app).get(`${path}/comments`).expect(200),
    retry: (observedRunId: string) => request(app).post(`${path}/retry`)
      .send({ observedRunId, idempotencyKey: crypto.randomUUID() }).expect(res => {
        if (res.status >= 300) throw new Error(`Retry refused: ${res.status} ${res.body.error}`);
      }),
    close: (status: "done" | "cancelled") => request(app).patch(path).send({ status }).expect(200),
    comment: (body: string, reopen = false) => request(app).post(`${path}/comments`)
      .send({ body, reopen }).expect(res => {
        if (res.status !== 201) throw new Error(`Comment refused: ${res.status} ${res.body.error}`);
      }),
  };
}
