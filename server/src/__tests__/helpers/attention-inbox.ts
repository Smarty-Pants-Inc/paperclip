import express from "express";
import request from "supertest";
import type { createDb } from "@paperclipai/db";
import { errorHandler } from "../../middleware/index.js";
import { attentionRoutes } from "../../routes/attention.js";

/**
 * Every item of a person's Inbox (the attention read behind it), in both views, that is about the task, whatever kind of
 * card carries it. The person reads as a board session member of the company.
 */
export async function inboxItemsAbout(db: ReturnType<typeof createDb>, input: { companyId: string; issueId: string; userId: string }) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    (req as unknown as { actor: unknown }).actor = { type: "board", source: "session", userId: input.userId,
      companyIds: [input.companyId], isInstanceAdmin: false };
    next();
  });
  app.use("/api", attentionRoutes(db));
  app.use(errorHandler);
  const found: Array<{ view: string; kind: string; id: string }> = [];
  for (const view of ["mine", "company"]) {
    const res = await request(app).get(`/api/companies/${input.companyId}/attention?view=${view}&all=true`);
    if (res.status !== 200) throw new Error(`attention read failed: ${res.status}`);
    for (const item of res.body.items as Array<Record<string, unknown>>) {
      if (JSON.stringify(item).includes(input.issueId)) found.push({ view, kind: String(item.sourceKind), id: String(item.id) });
    }
  }
  return found;
}
