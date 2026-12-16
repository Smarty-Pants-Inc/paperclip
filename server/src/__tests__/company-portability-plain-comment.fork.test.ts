import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issueAttachments, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { issueService } from "../services/issues.js";

// A person's message from the plain chat composer is marked in its comment metadata
// ({ version: 1, sections: [], bodyFormat: "plain" }). A company export writes the comment's metadata with its
// empty values removed, which drops `sections`, and import validates metadata strictly. The marked comment must
// survive that round trip with its body, metadata, order and attachment binding.
// Real PostgreSQL and the production export and import; the storage is a plain in-memory object store.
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
    const objectKey = `issues/${issue!.id}/notes.txt`;
    await svc.createAttachment({ issueId: issue!.id, issueCommentId: second.id, provider: "local_disk", objectKey, contentType: "text/plain",
      byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"), originalFilename: "notes.txt", createdByUserId: userId });
    const objects = new Map<string, Buffer>([[objectKey, bytes]]);
    const storage = {
      getObject: async (_companyId: string, key: string) => ({ stream: Readable.from([objects.get(key) ?? Buffer.alloc(0)]) }),
      putFile: async (input: { namespace: string; originalFilename: string | null; contentType: string; body: Buffer }) => {
        const key = `${input.namespace}/${input.originalFilename ?? "blob"}`;
        objects.set(key, input.body);
        return { provider: "local_disk", objectKey: key, contentType: input.contentType, byteSize: input.body.length,
          sha256: createHash("sha256").update(input.body).digest("hex"), originalFilename: input.originalFilename };
      },
    };
    const portability = companyPortabilityService(db, storage as never);
    const include = { company: true, agents: false, projects: false, issues: true };
    const exported = await portability.exportBundle(companyId, { include });
    const result = await portability.importBundle({
      source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include,
      target: { mode: "new_company", newCompanyName: "Plain copy" }, agents: "all", collisionStrategy: "rename",
    }, userId);
    expect(result.warnings.filter(warning => warning.includes("comment"))).toEqual([]);
    const [copy] = await db.select().from(issues).where(eq(issues.companyId, result.company.id));
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, copy!.id)).orderBy(asc(issueComments.createdAt));
    expect(comments.map(comment => comment.body)).toEqual([typed, "see the file, _not_ italic", "an older message, **bold**"]);
    expect(comments.map(comment => comment.metadata?.bodyFormat ?? null)).toEqual(["plain", "plain", null]);
    const [attachment] = await db.select().from(issueAttachments).where(eq(issueAttachments.issueId, copy!.id));
    expect(attachment!.issueCommentId).toBe(comments[1]!.id);
    expect(objects.get(`issues/${copy!.id}/notes.txt`)).toEqual(bytes);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
