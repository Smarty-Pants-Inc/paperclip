import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companies, companyMemberships, issueComments, issues, issueWorkProducts } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { companyRoutes } from "../routes/companies.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// Fork: what the accepted import RED does not cover: a task's and a work product's own mark, a promoted mark, the source server's ids, and
// a mark that cannot be read.
const quarantined = { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" as const };

describeEmbeddedPostgres("a company import keeps each low-trust mark and never raises trust", () => {
  const ctx = useEmbeddedPostgres("company-import-trust-mark");

  function app(companyIds: string[]) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds, isInstanceAdmin: true, source: "local_implicit",
        memberships: companyIds.map((companyId) => ({ companyId, membershipRole: "owner", status: "active" })) };
      next();
    });
    server.use("/api/companies", companyRoutes(ctx.db, undefined as never));
    server.use(errorHandler);
    return server;
  }

  async function exportSource() {
    const nonce = randomUUID().slice(0, 8);
    const [company] = await ctx.db.insert(companies).values({ name: `Marks ${nonce}`, issuePrefix: uniqueIssuePrefix("TM"),
      defaultResponsibleUserId: "board-user" }).returning();
    await ctx.db.insert(authUsers).values({ id: "board-user", name: "Owner", email: "owner@example.test", createdAt: new Date(), updatedAt: new Date() })
      .onConflictDoNothing();
    await ctx.db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: "board-user",
      membershipRole: "owner", status: "active" });
    const runId = randomUUID(), title = `Marked task ${nonce}`;
    const [issue] = await ctx.db.insert(issues).values({ companyId: company!.id, title, description: "Raw task text", status: "todo",
      priority: "medium", responsibleUserId: "board-user", sourceTrust: { ...quarantined, sourceRunId: runId } }).returning();
    const comment = (body: string, sourceTrust: typeof issueComments.$inferInsert.sourceTrust) => ({ companyId: company!.id, issueId: issue!.id,
      authorType: "system" as const, body, sourceTrust });
    await ctx.db.insert(issueComments).values([
      comment("quarantined comment", { ...quarantined, sourceRunId: runId }),
      comment("promoted comment", { preset: LOW_TRUST_REVIEW_PRESET, disposition: "promoted", sourceRunId: runId,
        promotedByActorType: "user", promotedByActorId: "board-user" }),
      comment("plain comment", null),
    ]);
    await ctx.db.insert(issueWorkProducts).values({ companyId: company!.id, issueId: issue!.id, type: "artifact", provider: "custom",
      title: "Raw artifact", status: "active", sourceTrust: { ...quarantined, sourceRunId: runId } });
    const exported = await request(app([company!.id])).post(`/api/companies/${company!.id}/exports`)
      .send({ include: { company: true, agents: false, projects: false, issues: true, skills: false } });
    expect(exported.status, JSON.stringify(exported.body)).toBe(200);
    return { companyId: company!.id, runId, title, bundle: exported.body as { rootPath: string; files: Record<string, unknown> } };
  }

  async function importedMarks(source: Awaited<ReturnType<typeof exportSource>>, files: Record<string, unknown>) {
    const response = await request(app([source.companyId])).post("/api/companies/import").send({
      source: { type: "inline", rootPath: source.bundle.rootPath, files, expectedFileCount: Object.keys(files).length },
      include: { company: true, agents: false, projects: false, issues: true, skills: false },
      target: { mode: "new_company", newCompanyName: `Copy ${randomUUID().slice(0, 8)}` }, collisionStrategy: "rename",
    });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [issue] = await ctx.db.select().from(issues)
      .where(and(eq(issues.companyId, response.body.company.id), eq(issues.title, source.title)));
    const comments = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, issue!.id));
    const [product] = await ctx.db.select().from(issueWorkProducts).where(eq(issueWorkProducts.issueId, issue!.id));
    const of = (body: string) => comments.find((row) => row.body === body)?.sourceTrust ?? null;
    return { task: issue!.sourceTrust, quarantined: of("quarantined comment"), promoted: of("promoted comment"), plain: of("plain comment"),
      product: product!.sourceTrust };
  }

  it("keeps the task's, comment's and work product's mark, without the source server's ids", async () => {
    const source = await exportSource();
    const text = JSON.stringify(source.bundle.files);
    expect(text).not.toContain(source.runId);
    expect(text).not.toContain("promotedByActorId");
    expect(await importedMarks(source, source.bundle.files)).toEqual({ task: quarantined, quarantined, product: quarantined, plain: null,
      promoted: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "promoted" } });
  });

  it("reads a mark it does not understand as quarantined", async () => {
    const source = await exportSource();
    const [name, manifest] = Object.entries(source.bundle.files).find(([file]) => file.endsWith(".paperclip.yaml"))!;
    const broken = String(manifest).replace(/(disposition: *"?)(quarantined|promoted)/g, "$1cleared");
    expect(broken).not.toBe(manifest);
    expect(await importedMarks(source, { ...source.bundle.files, [name]: broken })).toEqual({ task: quarantined, quarantined, promoted: quarantined,
      product: quarantined, plain: null });
  });
});
