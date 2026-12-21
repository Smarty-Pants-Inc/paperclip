import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueAttachments,
  issues,
} from "@paperclipai/db";

import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { issueService } from "../issues.js";
import {
  prepareReusedChatAttachment,
  type ChatAttachmentReuseSource,
} from "./chat-attachment-reuse.js";

async function listFiles(directory: string): Promise<string[]> {
  try {
    const entries = await readdir(directory, { withFileTypes: true });
    const files: string[] = [];
    for (const entry of entries) {
      const fullPath = path.join(directory, entry.name);
      if (entry.isDirectory()) {
        files.push(...(await listFiles(fullPath)));
      } else {
        files.push(fullPath);
      }
    }
    return files.sort();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw error;
  }
}

describe("chat attachment reuse storage cleanup after failure", () => {
  let temporary: Awaited<
    ReturnType<typeof startEmbeddedPostgresTestDatabase>
  > | null = null;
  let db: ReturnType<typeof createDb>;
  let storage: StorageService;
  let storageRoot: string;
  let fixtureCounter = 0;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-reuse-cleanup-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    storageRoot = await mkdtemp(
      path.join(tmpdir(), "chat-reuse-cleanup-storage-"),
    );
    await mkdir(storageRoot, { recursive: true });
    storage = createStorageService(createLocalDiskStorageProvider(storageRoot));
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    await rm(storageRoot, { recursive: true, force: true });
  }, 60_000);

  async function seedFixture() {
    fixtureCounter += 1;
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const userId = `reuse-user-${fixtureCounter}`;
    await db.insert(companies).values({
      id: companyId,
      name: `Reuse cleanup fixture ${fixtureCounter}`,
      issuePrefix: `RC${fixtureCounter}`,
      issueCounter: 1,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Reuse cleanup agent ${fixtureCounter}`,
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: {},
      status: "active",
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "member",
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      issueNumber: 1,
      identifier: `RC${fixtureCounter}-1`,
      title: "Prepare a reused attachment",
      status: "in_progress",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "assignment",
      triggerDetail: "system",
      contextSnapshot: {},
    });
    await db
      .update(issues)
      .set({ executionRunId: runId })
      .where(eq(issues.id, issueId));

    const sourceBody = Buffer.from(`source bytes ${fixtureCounter}\n`, "utf8");
    const sourceComment = await issueService(db).addComment(
      issueId,
      "Source upload",
      { userId },
    );
    const stored = await storage.putFile({
      companyId,
      namespace: `issues/${issueId}`,
      originalFilename: "source.txt",
      contentType: "text/plain",
      body: sourceBody,
    });
    const sourceAttachment = await issueService(db).createAttachment({
      issueId,
      issueCommentId: sourceComment.id,
      provider: stored.provider,
      objectKey: stored.objectKey,
      contentType: stored.contentType,
      byteSize: stored.byteSize,
      sha256: stored.sha256,
      originalFilename: stored.originalFilename,
      createdByUserId: userId,
    });
    const source: ChatAttachmentReuseSource = {
      sourceCommentId: sourceComment.id,
      attachmentId: sourceAttachment.id,
      filename: sourceAttachment.originalFilename ?? "source.txt",
      contentType: sourceAttachment.contentType,
      byteSize: sourceAttachment.byteSize,
      sha256: sourceAttachment.sha256,
      objectKey: sourceAttachment.objectKey,
      createdAt: sourceAttachment.createdAt,
    };
    return {
      companyId,
      agentId,
      issueId,
      runId,
      binding: { companyId, agentId, issueId, runId },
      source,
      sourceBody,
    };
  }

  it("keeps the stored object when addComment fails after the attachment row committed", async () => {
    const fixture = await seedFixture();
    const suffix = fixture.companyId.replaceAll("-", "_");
    const refuseComment = `refuse_reuse_comment_${suffix}`;
    await db.execute(sql.raw(`
      create function ${refuseComment}() returns trigger language plpgsql as $$
      begin raise exception 'comment insert refused for test'; end $$;
      create trigger ${refuseComment} before insert on issue_comments for each row
        when (new.company_id = '${fixture.companyId}'::uuid and new.issue_id = '${fixture.issueId}'::uuid)
        execute function ${refuseComment}();`));
    try {
      await expect(
        prepareReusedChatAttachment({
          db,
          binding: fixture.binding,
          source: fixture.source,
          title: "Prepared copy",
          storage,
        }),
      ).rejects.toThrow(/insert into "issue_comments"/);
    } finally {
      await db.execute(sql.raw(`
        drop trigger if exists ${refuseComment} on issue_comments;
        drop function if exists ${refuseComment}();`));
    }

    const rows = await db
      .select({ id: issueAttachments.id })
      .from(issueAttachments)
      .where(
        and(
          eq(issueAttachments.issueId, fixture.issueId),
          eq(issueAttachments.originatingRunId, fixture.runId),
        ),
      );
    expect(rows).toHaveLength(1);
    const resolved = await issueService(db).getAttachmentById(rows[0]!.id);
    expect(resolved).not.toBeNull();
    expect(
      resolved?.sha256,
    ).toBe(createHash("sha256").update(fixture.sourceBody).digest("hex"));
    expect(
      (await storage.headObject(fixture.companyId, resolved!.objectKey)).exists,
    ).toBe(true);
    const object = await storage.getObject(
      fixture.companyId,
      resolved!.objectKey,
    );
    const chunks: Buffer[] = [];
    for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
    expect(Buffer.concat(chunks)).toEqual(fixture.sourceBody);
  });

  it("deletes the uploaded object when createAttachment fails before its transaction commits", async () => {
    const fixture = await seedFixture();
    const companyDirectory = path.join(storageRoot, fixture.companyId);
    const before = await listFiles(companyDirectory);
    const suffix = fixture.companyId.replaceAll("-", "_");
    const refuseAttachment = `refuse_reuse_attachment_${suffix}`;
    await db.execute(sql.raw(`
      create function ${refuseAttachment}() returns trigger language plpgsql as $$
      begin raise exception 'attachment insert refused for test'; end $$;
      create trigger ${refuseAttachment} before insert on issue_attachments for each row
        when (new.company_id = '${fixture.companyId}'::uuid)
        execute function ${refuseAttachment}();`));
    try {
      await expect(
        prepareReusedChatAttachment({
          db,
          binding: fixture.binding,
          source: fixture.source,
          title: "Prepared copy",
          storage,
        }),
      ).rejects.toThrow(/insert into "issue_attachments"/);
    } finally {
      await db.execute(sql.raw(`
        drop trigger if exists ${refuseAttachment} on issue_attachments;
        drop function if exists ${refuseAttachment}();`));
    }

    expect(
      await db
        .select({ id: issueAttachments.id })
        .from(issueAttachments)
        .where(
          and(
            eq(issueAttachments.issueId, fixture.issueId),
            eq(issueAttachments.originatingRunId, fixture.runId),
          ),
        ),
    ).toEqual([]);
    expect(await listFiles(companyDirectory)).toEqual(before);
  });
});
