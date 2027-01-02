// test-budget:allow-standalone-db: the existing route suite replaces the search service; these requests run the real queries.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issueComments, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getStorageService } from "../storage/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { seedIssueReadVisibilityFixture } from "./helpers/issue-read-visibility-fixture.js";

describe("GET company search/extract by comment creation time", () => {
  const app = express();
  const createdAfter = "2026-05-01T08:00:00-04:00";
  const boundary = new Date(createdAfter);
  const before = new Date(boundary.getTime() - 1);
  const after = new Date(boundary.getTime() + 1);
  const oldId = randomUUID(), boundaryId = randomUUID(), newestId = randomUUID();
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let fixture: Awaited<ReturnType<typeof seedIssueReadVisibilityFixture>>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("search-comments-");
    db = createDb(database.connectionString);
    fixture = await seedIssueReadVisibilityFixture(db);
    const { companyId, publicIds, readerAgentId, unreadablePrivateIds } = fixture;
    // The issue with the older match has the more recent unrelated edit.
    await db.update(issues).set({ updatedAt: before }).where(eq(issues.id, publicIds[0]!));
    const comment = { companyId, issueId: publicIds[0]!, body: "needle", createdAt: after };
    await db.insert(issueComments).values([
      { ...comment, id: oldId, body: "old needle", createdAt: before },
      { ...comment, id: boundaryId, createdAt: boundary, authorUserId: fixture.users.operator },
      { ...comment, id: newestId, body: "needle NEEDLE", authorAgentId: readerAgentId },
      { ...comment, issueId: publicIds[1]!, createdAt: before },
      { ...comment, body: "https://example.test/a https://example.test/b" },
      { ...comment, body: "page order" },
      { ...comment, issueId: publicIds[1]!, body: "page order", createdAt: boundary },
      { ...comment, body: "visible marker" },
      { ...comment, body: "deleted marker", deletedAt: after },
      { ...comment, issueId: publicIds[2]!, body: "deleted marker", deletedAt: after },
      { ...comment, issueId: unreadablePrivateIds[0]!, body: "private marker" },
    ]);
    app.use((req, _res, next) => {
      req.actor = fixture.actors["agent key"] as typeof req.actor;
      next();
    });
    app.use("/api", issueRoutes(db, getStorageService()));
    app.use(errorHandler);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  function search(query: Record<string, string | number | undefined> = {}) {
    return request(app).get(`/api/companies/${fixture.companyId}/search/extract`)
      .query({ contains: "needle", scope: "comments", createdAfter, ...query });
  }

  it("rejects a non-comment scope or invalid timestamp with a plain error", async () => {
    for (const scope of [undefined, "all", "issues", "documents"]) {
      const { body } = await search({ scope }).expect(400);
      expect(body.error).toMatch(/createdAfter.*scope=comments/);
    }
    for (const invalid of ["", "yesterday", "2026-02-30T08:00:00Z", "2026-01-01", "2026-01-01T00:00:00+20:00"]) {
      const { body } = await search({ createdAfter: invalid }).expect(400);
      expect(body.error).toMatch(/createdAfter.*ISO/);
    }
  });

  it("excludes old-only issues before pagination and includes the boundary, newest first", async () => {
    const { body } = await search({ limit: 1 }).expect(200);
    expect(body.hasMore).toBe(false);
    expect(body.results).toMatchObject([{
      issueId: fixture.publicIds[0],
      matches: [{ source: { commentId: newestId } }, { source: { commentId: boundaryId } }],
      matchesTruncated: false,
    }]);
  });

  it("does not round the cutoff down to the previous millisecond", async () => {
    const { body } = await search({ createdAfter: "2026-05-01T12:00:00.000001Z" }).expect(200);
    expect(body.results).toMatchObject([{ matches: [{ source: { commentId: newestId } }] }]);
  });

  it("pages issues by their newest matching comment, not their last edit", async () => {
    const first = await search({ contains: "page order", limit: 1 }).expect(200);
    expect(first.body.results).toMatchObject([{ issueId: fixture.publicIds[0] }]);
    expect(first.body.hasMore).toBe(true);
    const second = await search({ contains: "page order", limit: 1, offset: 1 }).expect(200);
    expect(second.body.results).toMatchObject([{ issueId: fixture.publicIds[1] }]);
    expect(second.body.hasMore).toBe(false);
  });

  it("counts comments, not distinct words or URLs, and flags only an extra comment", async () => {
    const { body } = await search({ matchesPerIssue: 1 }).expect(200);
    expect(body.results).toMatchObject([{
      matches: [{ source: { commentId: newestId } }], matchesTruncated: true,
    }]);
    expect(body.truncated).toBe(true);
    const urls = await search({ kind: "url", contains: "example.test", matchesPerIssue: 1 }).expect(200);
    expect(urls.body.results).toMatchObject([{
      matches: [{ value: "https://example.test/a" }], matchesTruncated: false,
    }]);
  });

  it("returns the comment time and nullable agent author on each hit", async () => {
    const { body } = await search().expect(200);
    expect(body.results[0].matches[0]).toMatchObject({
      createdAt: after.toISOString(), authorAgentId: fixture.readerAgentId,
    });
    expect(body.results[0].matches[1]).toMatchObject({ createdAt: boundary.toISOString(), authorAgentId: null });
  });

  it("keeps the original oldest distinct match and wire shape without createdAfter", async () => {
    const { body } = await search({ createdAfter: undefined }).expect(200);
    expect(body.results).toHaveLength(2);
    const issue = body.results.find((row: { issueId: string }) => row.issueId === fixture.publicIds[0]);
    expect(issue.matches).toEqual([{
      value: "needle", field: "comment", label: "Comment", excerpt: "old needle",
      excerptTruncated: false, source: { type: "comment", commentId: oldId },
    }]);
    expect(body.truncated).toBe(false);
  });

  it("excludes deleted comments and issues this agent cannot read from both stages", async () => {
    const { body } = await search({ contains: "marker" }).expect(200);
    expect(body.results).toMatchObject([{
      issueId: fixture.publicIds[0], matches: [{ excerpt: "visible marker" }],
    }]);
  });
});
