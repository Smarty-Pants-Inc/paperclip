import { Writable } from "node:stream";
import express from "express";
import pino from "pino";
import request from "supertest";
import { expect, it } from "vitest";
import { createHttpLogger } from "../middleware/logger.js";

it("logs task-list and task read timings without query text or unrelated polling noise", async () => {
  const lines: string[] = [];
  const app = express();
  const stream = new Writable({
    write(chunk, _encoding, done) {
      lines.push(chunk.toString());
      done();
    },
  });
  app.use(createHttpLogger(pino(stream)));
  const api = express.Router();
  api.get("/companies/:companyId/issues", (_req, res) => res.json([]));
  api.get("/companies/:companyId/issues/count", (_req, res) => res.json({ count: 0 }));
  api.get("/companies/:companyId/activity", (_req, res) => res.json([]));
  app.use("/api", api);

  const list = "/api/companies/example/issues";
  const response = await request(app).get(list).query({ q: "private-search-text" }).expect(200);
  await request(app).head(`${list}/count`).expect(200);
  await request(app).get(list).set("If-None-Match", response.headers.etag!).expect(304);
  await request(app).get("/api/companies/example/activity").expect(200);

  expect(lines.join("")).not.toContain("private-search-text");
  expect(lines.map(line => JSON.parse(line))).toMatchObject([
    { level: 30, req: { method: "GET", url: list }, res: { statusCode: 200 }, responseTime: expect.any(Number) },
    { level: 30, req: { method: "HEAD", url: `${list}/count` }, res: { statusCode: 200 }, responseTime: expect.any(Number) },
  ]);
});
