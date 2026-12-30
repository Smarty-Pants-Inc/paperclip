import { randomUUID } from "node:crypto";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { companyRoutes } from "../routes/companies.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The tasks that an export's request names, by their numbers and by their ids. The real routes on real PostgreSQL.
describe("the tasks named for an export", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), otherCompanyId = randomUUID(), userId = randomUUID();
  const task = Object.fromEntries(["First", "Second", "Third", "Elsewhere"].map((title, index) => [title, { id: randomUUID(), title: `${title} task`, identifier: title === "Elsewhere" ? "ELSE-1" : `NAMED-${index + 1}` }]));
  const app = express();
  const titles = async (path: string, named: string[]) => {
    const { status, body } = await request(app).post(`/api/companies/${companyId}/${path}`).send({ include: { company: true, agents: false, projects: false, issues: true, skills: false }, issues: named });
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return { titles: (body.manifest.issues as Array<{ title: string }>).map(({ title }) => title).sort(), warnings: body.warnings as string[] };
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-export-named-tasks-");
    db = createDb(database.connectionString);
    await db.insert(companies).values([{ id: companyId, name: "Example company", issuePrefix: "NAMED" }, { id: otherCompanyId, name: "Other company", issuePrefix: "ELSE" }]);
    await db.insert(authUsers).values({ id: userId, name: "Kim", email: "kim@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(issues).values(Object.values(task).map((row, index) => ({ ...row, companyId: row === task.Elsewhere ? otherCompanyId : companyId, issueNumber: index + 1, status: "todo", createdByUserId: userId })));
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api/companies", companyRoutes(db, createStorageService(createLocalDiskStorageProvider(join(process.env.PAPERCLIP_HOME!, "storage")))));
    app.use(errorHandler);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  it.each(["export", "exports", "exports/preview"])("finds them the same way by number and by id at /%s", async (path) => {
    const { First, Second, Elsewhere } = task as Record<string, { id: string; title: string; identifier: string }>;
    expect.soft((await titles(path, [First!.identifier])).titles, "by its number").toEqual([First!.title]);
    expect.soft((await titles(path, [First!.id])).titles, "by its id alone").toEqual([First!.title]);
    expect.soft((await titles(path, [` ${First!.id.toUpperCase()} `])).titles, "by its id in capitals").toEqual([First!.title]);
    const both = await titles(path, [First!.identifier, Second!.id]);
    expect.soft(both.titles, "by its id beside a number").toEqual([First!.title, Second!.title]);
    expect.soft(both.warnings.filter((warning) => warning.includes("was not found"))).toEqual([]);
    const elsewhere = await titles(path, [First!.id, Elsewhere!.id]);
    expect.soft(elsewhere.titles, "another company's").toEqual([First!.title]);
    expect.soft(elsewhere.warnings).toContain(`Issue selector "${Elsewhere!.id}" was not found and was skipped.`);
  }, 60_000);
});
