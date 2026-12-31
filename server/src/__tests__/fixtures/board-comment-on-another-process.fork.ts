// A board request made by an API process that doesn't own the live turn.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { setTimeout as delay } from "node:timers/promises";
import { agentWakeupRequests, createDb } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";

const [companyId, issueId, userId, body] = process.argv.slice(2);
if (!companyId || !issueId || !userId || !body || !process.env.DATABASE_URL) throw new Error("Missing test arguments");
const db = createDb(process.env.DATABASE_URL);
const board = express().use(express.json(), (req, _res, next) => {
  req.actor = { type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
  next();
}).use("/api", issueRoutes(db, getStorageService())).use(errorHandler);
await request(board).post("/api/issues/" + issueId + "/comments").send({ body, clientRequestId: randomUUID() }).expect(201);
// The board responds before its post-commit wake has finished. Don't kill it in flight.
const end = Date.now() + 30_000;
while (Date.now() < end) {
  const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).limit(1);
  if (receipt) process.exit(0);
  await delay(100);
}
throw new Error("API did not queue the waiting comment");
