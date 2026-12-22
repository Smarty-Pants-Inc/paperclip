// Fork: export calls name their requester ("system": no requester); only that argument changed.
// test-budget:allow-standalone-db: fork-only export/import regression; company-portability.test.ts is upstream and cannot host this case.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { buffer } from "node:stream/consumers";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { issueService } from "../services/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

// A person's message from the plain chat composer is marked in its comment metadata
// ({ version: 1, sections: [], bodyFormat: "plain" }). A company export writes the comment's metadata with its
// empty values removed, which drops `sections`, and import validates metadata strictly. The marked comment must
// survive that round trip with its body, metadata, order and attachment binding.
// Real PostgreSQL, the production export and import, and local disk storage in the suite's isolated test home.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a plain chat message through company export and import", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("portability-plain-comment-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });

  it("keeps the body, the marker, the order and the file of each comment", async () => {
    const userId = `user-${randomUUID()}`, companyId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Plain source", issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const svc = issueService(db);
    const [issue] = await db.insert(issues).values({ companyId, title: "Plain chat", status: "todo", responsibleUserId: userId }).returning();
    const typed = "2**8 + 3**2";
    const first = await svc.addComment(issue!.id, typed, { userId }, { authorType: "user", bodyFormat: "plain" });
    const second = await svc.addComment(issue!.id, "see the file, _not_ italic", { userId }, { authorType: "user", bodyFormat: "plain" });
    const third = await svc.addComment(issue!.id, "an older message, **bold**", { userId }, { authorType: "user" });
    // Distinct, increasing times, so the order is the same on both sides.
    for (const [index, comment] of [first, second, third].entries()) {
      await db.update(issueComments).set({ createdAt: new Date(Date.UTC(2026, 11, 1, 10, index)) }).where(eq(issueComments.id, comment.id));
    }
    const bytes = Buffer.from("file bytes");
    const storage = createStorageService(createLocalDiskStorageProvider(join(process.env.PAPERCLIP_HOME!, "storage")));
    const stored = await storage.putFile({
      companyId, namespace: `issues/${issue!.id}`, originalFilename: "notes.txt", contentType: "text/plain", body: bytes,
    });
    await svc.createAttachment({ ...stored, issueId: issue!.id, issueCommentId: second.id, createdByUserId: userId });
    const portability = companyPortabilityService(db, storage);
    const include = { company: true, agents: false, projects: false, issues: true };
    const exported = await portability.exportBundle(companyId, { include }, { requester: "system" });
    const result = await portability.importBundle({
      source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include,
      target: { mode: "new_company", newCompanyName: "Plain copy" }, agents: "all", collisionStrategy: "rename",
    }, userId);
    expect(result.warnings.filter(warning => warning.includes("comment"))).toEqual([]);
    const [copy] = await db.select().from(issues).where(eq(issues.companyId, result.company.id));
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, copy!.id)).orderBy(asc(issueComments.createdAt));
    expect(comments.map(comment => comment.body)).toEqual([typed, "see the file, _not_ italic", "an older message, **bold**"]);
    expect(comments.map(comment => comment.metadata?.bodyFormat ?? null)).toEqual(["plain", "plain", null]);
    const attachments = await svc.listAttachments(copy!.id);
    expect(attachments).toHaveLength(1);
    expect(attachments[0]).toMatchObject({ issueCommentId: comments[1]!.id, originalFilename: "notes.txt" });
    const imported = await storage.getObject(result.company.id, attachments[0]!.objectKey);
    expect(await buffer(imported.stream)).toEqual(bytes);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
