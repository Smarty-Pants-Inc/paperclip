import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { HttpError } from "../../errors.js";
import { documentService } from "../documents.js";
import { issueService } from "../issues.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

type Call = { tool: string; callId: string; arguments: unknown };
type StartBridge = (options: {
  tools: Array<Record<string, unknown>>;
  handler: (call: Call) => Promise<unknown>;
  schemaPatternDialect?: "ecma" | "re2";
}) => Promise<{ url: string; secret: string; close(): Promise<void> }>;

const { startRunnerToolBridge } = (await import(
  new URL("../../../../packages/paperclip-runner/src/drivers/runner-tool-bridge.ts", import.meta.url).href
)) as { startRunnerToolBridge: StartBridge };
const { startOpenCodeMcpBridge } = (await import(
  new URL("../../../../packages/paperclip-runner/src/drivers/opencode/mcp-bridge.ts", import.meta.url).href
)) as { startOpenCodeMcpBridge: StartBridge };

/** Ways to write one UUID that PostgreSQL reads as the same value. */
const UUID_SPELLINGS: Record<string, (id: string) => string> = {
  uppercase: (id) => id.toUpperCase(),
  hyphenless: (id) => id.replaceAll("-", ""),
  braced: (id) => `{${id}}`,
  "groups of four": (id) => id.replaceAll("-", "").match(/.{4}/g)!.join("-"),
  "braced groups of four": (id) => `{${id.replaceAll("-", "").match(/.{4}/g)!.join("-")}}`,
};

describe("task tools accept short task numbers", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
  }, 60_000);

  afterAll(async () => {
    await server?.close();
    if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  });

  async function setupTasks(tag: string) {
    const fixture = await server.fixture({ disableWakeOnDemand: true });
    const docs = documentService(server.db);
    const activeIdentifier = `ACT${tag}-1`;
    const targetIdentifier = `SMA${tag}-123`;
    const siblingIdentifier = `SMA${tag}-124`;
    const foreignIdentifier = `OTH${tag}-123`;

    await server.db
      .update(issues)
      .set({ identifier: activeIdentifier })
      .where(eq(issues.id, fixture.issueId));

    const targetId = randomUUID();
    const siblingId = randomUUID();
    const foreignId = randomUUID();
    const teammateId = randomUUID();

    await server.db.insert(agents).values({
      id: teammateId,
      companyId: fixture.companyId,
      name: "Teammate",
      role: "engineer",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
      status: "active",
    });

    await server.db.insert(issues).values([
      {
        id: targetId,
        companyId: fixture.companyId,
        projectId: fixture.projectId,
        issueNumber: 123,
        identifier: targetIdentifier,
        title: "Target short-ref task",
        description: "Short-ref target description",
        status: "in_progress",
        assigneeAgentId: fixture.agentId,
      },
      {
        id: siblingId,
        companyId: fixture.companyId,
        projectId: fixture.projectId,
        issueNumber: 124,
        identifier: siblingIdentifier,
        title: "Sibling task for reassignment and blockers",
        status: "todo",
        assigneeAgentId: fixture.agentId,
      },
      {
        id: foreignId,
        companyId: fixture.foreignCompanyId,
        issueNumber: 123,
        identifier: foreignIdentifier,
        title: "Foreign company task",
        description: "Foreign secret description",
        status: "in_progress",
      },
    ]);

    const targetDoc = await docs.upsertIssueDocument({
      issueId: targetId,
      key: "notes",
      title: "Target notes",
      format: "markdown",
      body: "Target short-ref document body",
      baseRevisionId: null,
    });
    await docs.upsertIssueDocument({
      issueId: foreignId,
      key: "notes",
      title: "Foreign notes",
      format: "markdown",
      body: "Foreign company private body",
      baseRevisionId: null,
    });

    const enqueueWakeup = vi.fn().mockResolvedValue({ id: randomUUID() });
    const stopTaskForReassignment = vi.fn().mockResolvedValue(undefined);
    const authority = new PaperclipRunnerToolAuthority(server.db, {
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      issueId: fixture.issueId,
      runId: fixture.runId,
      apiUrl: fixture.apiUrl,
      storage: fixture.storage,
      apiToolsEnabled: true,
      enqueueWakeup,
      stopTaskForReassignment,
    });

    return {
      fixture,
      authority,
      docs,
      activeIdentifier,
      targetId,
      targetIdentifier,
      targetRevisionId: targetDoc.document.latestRevisionId!,
      siblingId,
      siblingIdentifier,
      foreignId,
      foreignIdentifier,
      teammateId,
    };
  }

  it.each([
    ["runner-tool-bridge", startRunnerToolBridge],
    ["opencode-mcp-bridge", startOpenCodeMcpBridge],
  ] as const)("resolves short task numbers for bridge task tools (%s)", async (_label, start) => {
    const s = await setupTasks(_label === "runner-tool-bridge" ? "A" : "B");
    const handler = vi.fn((call: Call) => s.authority.execute(call));
    const bridge = await start({
      tools: s.authority.definitions(),
      handler,
      schemaPatternDialect: "re2",
    });
    let rpcId = 0;
    const call = async (name: string, args: Record<string, unknown>) => {
      const response = await fetch(bridge.url, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${bridge.secret}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: ++rpcId,
          method: "tools/call",
          params: { name, arguments: args },
        }),
      });
      const rpc = (await response.json()) as {
        result: { isError?: boolean; content: Array<{ text: string }> };
      };
      return rpc.result;
    };

    try {
      // A value that is neither a UUID nor a short number does not reach the handler.
      const malformed = await call("get_task", { taskId: "not-a-uuid" });
      expect(malformed.isError).toBe(true);
      expect(handler).not.toHaveBeenCalled();

      // Short task number works on get_task (uppercase and lowercase), list/read/write_task_document, and comment_on_task.
      const fetched = await call("get_task", { taskId: s.targetIdentifier });
      expect(fetched.isError).not.toBe(true);
      expect(JSON.parse(fetched.content[0]!.text)).toMatchObject({
        ok: true,
        status: 200,
        data: expect.objectContaining({ id: s.targetId, identifier: s.targetIdentifier }),
      });

      const fetchedLower = await call("get_task", { taskId: s.targetIdentifier.toLowerCase() });
      expect(fetchedLower.isError).not.toBe(true);
      expect(JSON.parse(fetchedLower.content[0]!.text)).toMatchObject({
        ok: true,
        status: 200,
        data: expect.objectContaining({ id: s.targetId }),
      });

      const listed = await call("list_task_documents", { taskId: s.targetIdentifier });
      expect(listed.isError).not.toBe(true);
      expect(listed.content[0]!.text).toContain("Target notes");

      const read = await call("read_task_document", { taskId: s.targetIdentifier, key: "notes" });
      expect(read.isError).not.toBe(true);
      expect(read.content[0]!.text).toContain("Target short-ref document body");
      expect(read.content[0]!.text).toContain(s.targetRevisionId);

      const written = await call("write_task_document", {
        taskId: s.targetIdentifier,
        key: "notes",
        title: "Updated notes",
        body: "Updated via short task number",
        baseRevisionId: s.targetRevisionId,
      });
      expect(written.isError).not.toBe(true);
      expect(JSON.parse(written.content[0]!.text)).toMatchObject({ ok: true, status: 200 });
      expect((await s.docs.getIssueDocumentByKey(s.targetId, "notes"))?.body).toBe(
        "Updated via short task number",
      );

      const commented = await call("comment_on_task", {
        taskId: s.targetIdentifier,
        body: "Comment posted via short task number",
      });
      expect(commented.isError).not.toBe(true);
      expect(JSON.parse(commented.content[0]!.text)).toMatchObject({ ok: true, status: 201 });
      const comments = await server.db
        .select({ body: issueComments.body })
        .from(issueComments)
        .where(eq(issueComments.issueId, s.targetId));
      expect(comments.map((c) => c.body)).toContain("Comment posted via short task number");

      // Another company's task: the short number gives the same answer as the UUID.
      for (const [tool, extra] of [
        ["get_task", {}],
        ["list_task_documents", {}],
        ["read_task_document", { key: "notes" }],
        [
          "write_task_document",
          { key: "notes", title: "Probe", body: "Probe body", baseRevisionId: null },
        ],
        ["comment_on_task", { body: "Foreign probe comment" }],
      ] as const) {
        const byUuid = await call(tool, { taskId: s.foreignId, ...extra });
        const byShort = await call(tool, { taskId: s.foreignIdentifier, ...extra });
        expect(byShort.isError).not.toBe(true);
        const parsedUuid = JSON.parse(byUuid.content[0]!.text) as { ok: boolean; status: number; data?: unknown };
        const parsedShort = JSON.parse(byShort.content[0]!.text) as { ok: boolean; status: number; data?: unknown };
        expect(parsedShort).toMatchObject({ ok: false, status: 404 });
        expect(parsedShort.status).toBe(parsedUuid.status);
        expect(parsedShort.data).toEqual(parsedUuid.data);
        expect(byShort.content[0]!.text).not.toContain("Foreign company private body");
        expect(byShort.content[0]!.text).not.toContain("Foreign secret description");
      }

      // The other company's task stays as it was.
      expect((await s.docs.getIssueDocumentByKey(s.foreignId, "notes"))?.body).toBe(
        "Foreign company private body",
      );
      expect(
        await server.db
          .select({ id: issueComments.id })
          .from(issueComments)
          .where(eq(issueComments.issueId, s.foreignId)),
      ).toHaveLength(0);
    } finally {
      await bridge.close();
    }
  }, 30_000);

  it("resolves short task numbers for native task tools like UUIDs", async () => {
    const s = await setupTasks("C");

    // 1. reassign_task: takes a short number and replays under the UUID with the same idempotencyKey.
    const reassignArgs = {
      idempotencyKey: "reassign-short",
      taskId: s.siblingIdentifier,
      assigneeActorId: s.teammateId,
      expectedAssigneeActorId: s.fixture.agentId,
      expectedStatusVersion: 0,
      reason: "Handing off via short identifier",
    };
    const reassigned = await s.authority.execute({
      tool: "reassign_task",
      callId: "reassign-short-1",
      arguments: reassignArgs,
    });
    const [reassignedRow] = await server.db.select().from(issues).where(eq(issues.id, s.siblingId));
    expect(reassignedRow?.assigneeAgentId).toBe(s.teammateId);

    // Retry with the UUID and the same idempotency key replays identically.
    await expect(
      s.authority.execute({
        tool: "reassign_task",
        callId: "reassign-short-replay-uuid",
        arguments: { ...reassignArgs, taskId: s.siblingId },
      }),
    ).resolves.toEqual(reassigned);

    // Crash recovery with the short task number replays cleanly.
    await expect(
      s.authority.recover({
        tool: "reassign_task",
        callId: "reassign-short-1",
        arguments: reassignArgs,
      }),
    ).resolves.toEqual({ result: reassigned });

    // The current task's own short number gives the same answer as its UUID.
    await expect(
      s.authority.execute({
        tool: "reassign_task",
        callId: "reassign-self-short",
        arguments: { ...reassignArgs, idempotencyKey: "reassign-self", taskId: s.activeIdentifier },
      }),
    ).rejects.toThrow("paperclip_runner_reassignment_current_task");

    // Another company's short number gives the same answer as its UUID.
    const reassignForeignUuidErr = await s.authority
      .execute({
        tool: "reassign_task",
        callId: "reassign-foreign-uuid",
        arguments: { ...reassignArgs, idempotencyKey: "reassign-f-u", taskId: s.foreignId },
      })
      .catch((e: unknown) => e);
    const reassignForeignShortErr = await s.authority
      .execute({
        tool: "reassign_task",
        callId: "reassign-foreign-short",
        arguments: { ...reassignArgs, idempotencyKey: "reassign-f-s", taskId: s.foreignIdentifier },
      })
      .catch((e: unknown) => e);
    expect(reassignForeignShortErr).toBeInstanceOf(Error);
    expect((reassignForeignShortErr as Error).message).toBe(
      (reassignForeignUuidErr as Error).message,
    );
    expect((reassignForeignShortErr as Error).message).toBe("paperclip_runner_task_not_found");

    // 2. set_task_monitor: schedules and clears by short number.
    const monitor = {
      nextCheckAt: new Date(Date.now() + 60_000).toISOString(),
      notes: "Follow up on target task",
    };
    const scheduled = (await s.authority.execute({
      tool: "set_task_monitor",
      callId: "monitor-short",
      arguments: {
        taskId: s.targetIdentifier,
        idempotencyKey: "monitor-short-set",
        monitor,
      },
    })) as { taskId: string; monitor: { status: string } };
    expect(scheduled.taskId).toBe(s.targetId);
    expect(scheduled.monitor.status).toBe("scheduled");

    const cleared = (await s.authority.execute({
      tool: "set_task_monitor",
      callId: "monitor-short-clear",
      arguments: {
        taskId: s.targetIdentifier.toLowerCase(),
        idempotencyKey: "monitor-short-clear",
        monitor: null,
      },
    })) as { taskId: string; monitor: { status: string } };
    expect(cleared.taskId).toBe(s.targetId);
    expect(cleared.monitor.status).toBe("cleared");

    const monitorForeignUuidErr = await s.authority
      .execute({
        tool: "set_task_monitor",
        callId: "monitor-foreign-uuid",
        arguments: { taskId: s.foreignId, idempotencyKey: "mon-f-u", monitor },
      })
      .catch((e: unknown) => e);
    const monitorForeignShortErr = await s.authority
      .execute({
        tool: "set_task_monitor",
        callId: "monitor-foreign-short",
        arguments: { taskId: s.foreignIdentifier, idempotencyKey: "mon-f-s", monitor },
      })
      .catch((e: unknown) => e);
    expect(monitorForeignShortErr).toBeInstanceOf(HttpError);
    expect((monitorForeignShortErr as HttpError).status).toBe(
      (monitorForeignUuidErr as HttpError).status,
    );
    expect((monitorForeignShortErr as HttpError).message).toBe(
      (monitorForeignUuidErr as HttpError).message,
    );

    // 3. create_task: resolves parentTaskId and blockedByTaskIds (including mixed short + UUID).
    const created = (await s.authority.execute({
      tool: "create_task",
      callId: "create-short",
      arguments: {
        idempotencyKey: "create-short-1",
        title: "Child created with short refs",
        parentTaskId: s.targetIdentifier,
        blockedByTaskIds: [s.siblingIdentifier],
      },
    })) as { task: { id: string; parentId: string; status: string } };
    expect(created.task.parentId).toBe(s.targetId);
    expect(created.task.status).toBe("blocked");
    await expect(issueService(server.db).getRelationSummaries(created.task.id)).resolves.toMatchObject({
      blockedBy: [expect.objectContaining({ id: s.siblingId })],
    });

    const createParentUuidErr = await s.authority
      .execute({
        tool: "create_task",
        callId: "create-foreign-parent-uuid",
        arguments: {
          idempotencyKey: "create-fp-u",
          title: "Foreign parent UUID",
          parentTaskId: s.foreignId,
        },
      })
      .catch((e: unknown) => e);
    const createParentShortErr = await s.authority
      .execute({
        tool: "create_task",
        callId: "create-foreign-parent-short",
        arguments: {
          idempotencyKey: "create-fp-s",
          title: "Foreign parent short",
          parentTaskId: s.foreignIdentifier,
        },
      })
      .catch((e: unknown) => e);
    expect((createParentShortErr as Error).message).toBe((createParentUuidErr as Error).message);
    expect((createParentShortErr as Error).message).toBe("paperclip_runner_task_not_found");

    const createBlockerUuidErr = await s.authority
      .execute({
        tool: "create_task",
        callId: "create-foreign-blocker-uuid",
        arguments: {
          idempotencyKey: "create-fb-u",
          title: "Foreign blocker UUID",
          blockedByTaskIds: [s.foreignId],
        },
      })
      .catch((e: unknown) => e);
    const createBlockerShortErr = await s.authority
      .execute({
        tool: "create_task",
        callId: "create-foreign-blocker-short",
        arguments: {
          idempotencyKey: "create-fb-s",
          title: "Foreign blocker short",
          blockedByTaskIds: [s.foreignIdentifier],
        },
      })
      .catch((e: unknown) => e);
    expect(createBlockerShortErr).toBeInstanceOf(HttpError);
    expect((createBlockerShortErr as HttpError).status).toBe(
      (createBlockerUuidErr as HttpError).status,
    );
    expect((createBlockerShortErr as HttpError).message).toBe(
      (createBlockerUuidErr as HttpError).message,
    );

    // 4. set_dependencies: resolves blockedByTaskIds.
    await s.authority.execute({
      tool: "set_dependencies",
      callId: "deps-short",
      arguments: {
        idempotencyKey: "deps-short-1",
        blockedByTaskIds: [s.targetIdentifier, s.siblingId],
      },
    });
    await expect(issueService(server.db).getRelationSummaries(s.fixture.issueId)).resolves.toMatchObject({
      blockedBy: expect.arrayContaining([
        expect.objectContaining({ id: s.targetId }),
        expect.objectContaining({ id: s.siblingId }),
      ]),
    });

    const depsForeignUuidErr = await s.authority
      .execute({
        tool: "set_dependencies",
        callId: "deps-foreign-uuid",
        arguments: { idempotencyKey: "deps-f-u", blockedByTaskIds: [s.foreignId] },
      })
      .catch((e: unknown) => e);
    const depsForeignShortErr = await s.authority
      .execute({
        tool: "set_dependencies",
        callId: "deps-foreign-short",
        arguments: { idempotencyKey: "deps-f-s", blockedByTaskIds: [s.foreignIdentifier] },
      })
      .catch((e: unknown) => e);
    expect(depsForeignShortErr).toBeInstanceOf(HttpError);
    expect((depsForeignShortErr as HttpError).status).toBe(
      (depsForeignUuidErr as HttpError).status,
    );
    expect((depsForeignShortErr as HttpError).message).toBe(
      (depsForeignUuidErr as HttpError).message,
    );

    // 5. create_coordinated_tasks: resolves tasks[].parentId and tasks[].blockedByIssueIds.
    const coordinated = (await s.authority.execute({
      tool: "create_coordinated_tasks",
      callId: "coord-short",
      arguments: {
        tasks: [
          {
            title: "Coordinated task via short refs",
            parentId: s.targetIdentifier,
            blockedByIssueIds: [s.siblingIdentifier],
          },
        ],
      },
    })) as { tasks: Array<{ issueId: string }> };
    const [coordIssue] = await server.db
      .select()
      .from(issues)
      .where(eq(issues.id, coordinated.tasks[0]!.issueId));
    expect(coordIssue?.parentId).toBe(s.targetId);
    await expect(issueService(server.db).getRelationSummaries(coordIssue!.id)).resolves.toMatchObject({
      blockedBy: [expect.objectContaining({ id: s.siblingId })],
    });

    const coordForeignUuidErr = await s.authority
      .execute({
        tool: "create_coordinated_tasks",
        callId: "coord-foreign-uuid",
        arguments: { tasks: [{ title: "Foreign coord UUID", blockedByIssueIds: [s.foreignId] }] },
      })
      .catch((e: unknown) => e);
    const coordForeignShortErr = await s.authority
      .execute({
        tool: "create_coordinated_tasks",
        callId: "coord-foreign-short",
        arguments: {
          tasks: [{ title: "Foreign coord short", blockedByIssueIds: [s.foreignIdentifier] }],
        },
      })
      .catch((e: unknown) => e);
    expect(coordForeignShortErr).toBeInstanceOf(HttpError);
    expect((coordForeignShortErr as HttpError).status).toBe(
      (coordForeignUuidErr as HttpError).status,
    );
    expect((coordForeignShortErr as HttpError).message).toBe(
      (coordForeignUuidErr as HttpError).message,
    );

    // 6. comment_on_task crash recovery with short task number replays saved receipt cleanly.
    const commentCall = {
      tool: "comment_on_task",
      callId: "comment-recover-short",
      arguments: { taskId: s.targetIdentifier, body: "Recoverable short-ref comment" },
    };
    const commentResult = await s.authority.execute(commentCall);
    await expect(s.authority.recover(commentCall)).resolves.toEqual({ result: commentResult });
  }, 30_000);

  it("saves wakeWhen on a monitor targeting another owned task by short number", async () => {
    const s = await setupTasks("WAKE");
    const wakeWhen = [s.siblingIdentifier];
    const nextCheckAt = new Date(Date.now() + 86_400_000).toISOString();
    await expect(s.authority.execute({
      tool: "set_task_monitor",
      callId: randomUUID(),
      arguments: {
        taskId: s.targetIdentifier.toLowerCase(),
        idempotencyKey: randomUUID(),
        monitor: { nextCheckAt, notes: "Check the result", wakeWhen },
      },
    })).resolves.toMatchObject({ taskId: s.targetId, monitor: { status: "scheduled", nextCheckAt, wakeWhen } });
    const [target] = await server.db.select({ policy: issues.executionPolicy })
      .from(issues).where(eq(issues.id, s.targetId));
    expect(target?.policy?.monitor).toMatchObject({ nextCheckAt, wakeWhen });
  });

  const referenceCases = [
    ["get_task", "taskId"],
    ["list_task_documents", "taskId"],
    ["read_task_document", "taskId"],
    ["write_task_document", "taskId"],
    ["comment_on_task", "taskId"],
    ["reassign_task", "taskId"],
    ["set_task_monitor", "taskId"],
    ["create_task", "parentTaskId"],
    ["create_task", "blockedByTaskIds"],
    ["set_dependencies", "blockedByTaskIds"],
    ["create_coordinated_tasks", "parentId"],
    ["create_coordinated_tasks", "blockedByIssueIds"],
  ] as const;

  it.each(referenceCases)("%s: %s gives the same answer by number and UUID", async (tool, field) => {
    const s = await setupTasks((tool + field).replaceAll("_", "").toUpperCase());
    await server.db.update(issues).set({ visibility: "private", assigneeAgentId: null })
      .where(eq(issues.id, s.targetId));
    const execute = (name: string, args: Record<string, unknown>) =>
      s.authority.execute({ tool: name, callId: randomUUID(), arguments: args });
    await expect(execute("get_task", { taskId: s.targetId })).resolves.toMatchObject({ ok: false, status: 404 });
    if (tool === "set_dependencies") {
      await execute(tool, { idempotencyKey: randomUUID(), blockedByTaskIds: [s.siblingId] });
    }
    const taskRows = () => server.db.select({
      id: issues.id, assignee: issues.assigneeAgentId, policy: issues.executionPolicy, parent: issues.parentId,
    }).from(issues).where(eq(issues.companyId, s.fixture.companyId)).orderBy(issues.id);
    const before = await taskRows();
    const argsFor = (taskId: string) => {
      const idempotencyKey = randomUUID();
      const ref = { [field]: field.endsWith("Ids") ? [taskId] : taskId };
      switch (tool) {
        case "read_task_document": return { taskId, key: "notes" };
        case "write_task_document": return { taskId, key: "notes", title: "Change", body: "Changed", baseRevisionId: s.targetRevisionId };
        case "comment_on_task": return { taskId, body: "Comment" };
        case "reassign_task": return { taskId, idempotencyKey, assigneeActorId: s.teammateId,
          expectedAssigneeActorId: null, expectedStatusVersion: 0, reason: "Hand off" };
        case "set_task_monitor": return { taskId, idempotencyKey, monitor: null };
        case "set_dependencies": return { idempotencyKey, ...ref };
        case "create_task": return { idempotencyKey, title: "New task", ...ref };
        case "create_coordinated_tasks": return { tasks: [{ title: "First" }, { title: "Second", ...ref }] };
        default: return { taskId };
      }
    };
    const answerTo = async (ref: string) => {
      const result = await execute(tool, argsFor(ref)).catch((error: unknown) => error);
      if (result instanceof Error) {
        return { message: result.message, status: result instanceof HttpError ? result.status : null,
          details: result instanceof HttpError ? result.details : undefined };
      }
      expect(result).toMatchObject({ ok: false, status: 404 });
      return (result as { data: unknown }).data;
    };
    const missing = await answerTo(randomUUID());
    if (field === "blockedByTaskIds") expect(missing).toMatchObject({ status: 422 });
    const spellings = field === "blockedByTaskIds" ? Object.values(UUID_SPELLINGS).map((spell) => spell(s.targetId)) : [];
    for (const ref of [s.targetId, s.targetIdentifier.toLowerCase(), "ABSENT-987654", ...spellings]) {
      const answer = await answerTo(ref);
      expect(answer).toEqual(missing);
      expect(JSON.stringify(answer)).not.toContain(s.targetId);
      if (tool === "set_dependencies") {
        await expect(issueService(server.db).getRelationSummaries(s.fixture.issueId)).resolves.toMatchObject({
          blockedBy: [expect.objectContaining({ id: s.siblingId })],
        });
      }
    }
    expect(await taskRows()).toEqual(before);
    expect((await s.docs.getIssueDocumentByKey(s.targetId, "notes"))?.latestRevisionId).toBe(s.targetRevisionId);
    expect(await server.db.select().from(issueComments).where(eq(issueComments.issueId, s.targetId))).toHaveLength(0);
  }, 30_000);

  it.each(Object.entries(UUID_SPELLINGS))("create_task and set_dependencies take a UUID as %s", async (_name, spell) => {
    const s = await setupTasks(randomUUID().slice(0, 8).toUpperCase());
    const ref = spell(s.siblingId);
    const execute = async (tool: string, args: Record<string, unknown>) => {
      const call = { tool, callId: randomUUID(), arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: [ref], ...args } };
      const result = await s.authority.execute(call);
      await expect(s.authority.recover(call)).resolves.toEqual({ result });
      // A receipt keeps a UUID as the caller wrote it, so that a retry finds it.
      const [run] = await server.db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, s.fixture.runId));
      expect(run?.resultJson).toMatchObject({
        semanticToolReceipts: { [call.arguments.idempotencyKey]: { input: call.arguments } },
      });
      return result;
    };
    const created = await execute("create_task", { title: "Child", parentTaskId: ref }) as { task: { id: string; parentId: string } };
    expect(created.task.parentId).toBe(s.siblingId);
    await execute("set_dependencies", {});
    for (const id of [created.task.id, s.fixture.issueId]) {
      await expect(issueService(server.db).getRelationSummaries(id)).resolves.toMatchObject({
        blockedBy: [expect.objectContaining({ id: s.siblingId })],
      });
    }
  }, 30_000);

  it("a repeated or recovered call reads its blockers again", async () => {
    const s = await setupTasks("REPLAY");
    const call = {
      tool: "set_dependencies", callId: randomUUID(),
      arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: [s.targetIdentifier, s.siblingId] },
    };
    const result = await s.authority.execute(call);
    await expect(s.authority.recover(call)).resolves.toEqual({ result });
    await server.db.update(issues).set({ visibility: "private", assigneeAgentId: null })
      .where(eq(issues.id, s.targetId));
    await expect(s.authority.execute(call)).rejects.toMatchObject({ status: 422 });
    await expect(s.authority.recover(call)).rejects.toMatchObject({ status: 422 });
  });

  it("issues no extra identifier lookup query when task tools receive UUIDs", async () => {
    const s = await setupTasks("D");
    const queries: string[] = [];
    const db = drizzle(server.db.$client, {
      schema: server.db._.fullSchema,
      logger: { logQuery: (query) => queries.push(query) },
    }) as typeof server.db;
    const measured = new PaperclipRunnerToolAuthority(db, {
      companyId: s.fixture.companyId,
      agentId: s.fixture.agentId,
      issueId: s.fixture.issueId,
      runId: s.fixture.runId,
      apiUrl: s.fixture.apiUrl,
      storage: s.fixture.storage,
      apiToolsEnabled: true,
    });

    queries.length = 0;
    const fetched = (await measured.execute({
      tool: "get_task",
      callId: "uuid-fast-path",
      arguments: { taskId: s.targetId },
    })) as { ok: boolean; status: number };
    expect(fetched).toMatchObject({ ok: true, status: 200 });
    const lookups = () => queries.filter((q) => /"identifier"\s+(?:in\s*\(|=\s*\$)/i.test(q));
    expect(lookups()).toHaveLength(0);
    await expect(measured.execute({
      tool: "get_task", callId: "short-control", arguments: { taskId: s.targetIdentifier },
    })).resolves.toMatchObject({ ok: true, status: 200 });
    expect(lookups()).toHaveLength(1);
  }, 30_000);
});
