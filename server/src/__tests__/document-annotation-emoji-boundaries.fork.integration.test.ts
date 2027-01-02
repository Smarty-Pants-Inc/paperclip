import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  documentAnnotationAnchorSnapshots as snapshots,
  documentAnnotationComments as comments,
  documentAnnotationThreads as threads,
  documents,
  routineDocuments,
} from "@paperclipai/db";
import { createDocumentAnchorSelector, projectMarkdownToText, resolveProjectionRange } from "@paperclipai/shared";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;

beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
  server = await startRunnerApiTestServer();
}, 90_000);

afterAll(async () => {
  await server?.close();
  vi.unstubAllEnvs();
});

async function openDocument(kind: "task" | "routine", body: string) {
  const f = await server.fixture({ conversation: true, disableWakeOnDemand: true });
  const token = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId, f.responsibleUserId);
  if (!token) throw new Error("Missing test agent identity");

  async function send(method: string, path: string, input: unknown, status: number) {
    const response = await fetch(`${server.apiUrl}/api/${path}`, {
      method,
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json", "X-Paperclip-Run-Id": f.runId },
      body: JSON.stringify(input),
    });
    const text = await response.text();
    expect(response.status, text).toBe(status);
    return JSON.parse(text);
  }

  const taskPath = `issues/${f.issueId}/documents/draft`;
  const created = kind === "task"
    ? await send("PUT", taskPath, { body, format: "markdown", baseRevisionId: null }, 201)
    : await send("POST", `companies/${f.companyId}/routines`, {
      title: "Read draft", description: body, assigneeAgentId: f.agentId,
    }, 201);
  const routinePath = `routines/${created.id}`;
  const path = kind === "task" ? taskPath : `${routinePath}/description`;
  // A routine and its description have separate revision IDs.
  const documentId: string = kind === "task" ? created.id : (await server.db.select().from(routineDocuments)
    .where(eq(routineDocuments.routineId, created.id)))[0].documentId;
  const read = async () => (await server.db.select().from(documents).where(eq(documents.id, documentId)))[0];
  const doc = await read();
  return {
    doc,
    rows: async () => ({
      threads: await server.db.select().from(threads).where(eq(threads.documentId, documentId)),
      comments: await server.db.select().from(comments).where(eq(comments.documentId, documentId)),
      snapshots: await server.db.select().from(snapshots).where(eq(snapshots.documentId, documentId)),
    }),
    comment: (selector: ReturnType<typeof createDocumentAnchorSelector>, status = 201) =>
      send("POST", `${path}/annotations`, {
        baseRevisionId: doc.latestRevisionId, baseRevisionNumber: doc.latestRevisionNumber,
        selector, body: "Check this passage",
      }, status),
    rewrite: async (next: string) => {
      const baseRevisionId = created.latestRevisionId;
      if (kind === "task") await send("PUT", taskPath, { body: next, format: "markdown", baseRevisionId }, 200);
      else await send("PATCH", routinePath, { description: next, baseRevisionId }, 200);
      return read();
    },
  };
}

function select(body: string, exact: string) {
  const projection = projectMarkdownToText(body);
  const start = projection.text.indexOf(exact);
  const range = resolveProjectionRange(projection, start, start + exact.length);
  if (!range) throw new Error("Missing test passage");
  return createDocumentAnchorSelector(projection, range);
}

const left = "a".repeat(46) + " ";
const right = " " + "b".repeat(46);

describe.each(["task", "routine"] as const)("%s document annotations", (kind) => {
  it.each([
    { edge: "before", body: `🎂${left}word here.`, prefix: left, suffix: " here." },
    { edge: "after", body: `Here word${right}🎂`, prefix: "Here ", suffix: right },
    { edge: "whole emoji", body: `🎂${left.slice(1)}word here.`, prefix: `🎂${left.slice(1)}`, suffix: " here." },
    { edge: "old prefix", body: "A word here.", prefix: "A ", suffix: " here." },
    { edge: "old suffix", body: "A word here.", prefix: "A ", suffix: " here." },
  ])("saves one comment with the verified context: $edge", async ({ edge, body, prefix, suffix }) => {
    const target = await openDocument(kind, body);
    const selector = select(body, "word");
    if (edge === "old prefix") selector.quote.prefix = "\uDF82" + prefix;
    if (edge === "old suffix") selector.quote.suffix = suffix + "\uD83C";
    const thread = await target.comment(selector);
    if (edge === "before" || edge === "after") expect(selector.quote).toEqual({ exact: "word", prefix, suffix });
    const rows = await target.rows();
    expect(rows.comments).toMatchObject([{ threadId: thread.id, body: "Check this passage" }]);
    expect(rows.threads).toMatchObject([{
      id: thread.id, status: "open", anchorState: "active", currentRevisionId: target.doc.latestRevisionId,
      selectedText: "word", prefixText: prefix, suffixText: suffix,
      normalizedStart: body.indexOf("word"), normalizedEnd: body.indexOf("word") + 4,
      anchorSelector: { quote: { exact: "word", prefix, suffix }, position: selector.position },
    }]);
  });

  it("keeps both whole emoji in the selected passage", async () => {
    const body = "🎂word🎂";
    const target = await openDocument(kind, body);
    await target.comment(select(body, body));
    expect((await target.rows()).threads).toMatchObject([{
      selectedText: body, anchorSelector: { quote: { exact: body, prefix: "", suffix: "" } },
    }]);
  });

  it.each([
    { edge: "start", exact: "\uDF82word" },
    { edge: "end", exact: "word\uD83C" },
  ])("rejects a selection that splits an emoji at its $edge", async ({ exact }) => {
    const body = "🎂word🎂";
    const target = await openDocument(kind, body);
    await target.comment(select(body, exact), 422);
    expect(await target.rows()).toEqual({ threads: [], comments: [], snapshots: [] });
  });

  it("moves both open comments to the new revision when a context cut splits an emoji", async () => {
    const original = "word here.";
    const target = await openDocument(kind, original);
    const first = await target.comment(select(original, "word"));
    const second = await target.comment(select(original, "here"));
    const body = `🎂${left}${original}`;
    const next = await target.rewrite(body);
    expect(next.latestBody).toBe(body);
    expect(next.latestRevisionNumber).toBe(target.doc.latestRevisionNumber + 1);
    const rows = await target.rows();
    expect(rows.threads).toHaveLength(2);
    expect(rows.comments).toHaveLength(2);
    expect(rows.snapshots).toHaveLength(2);
    for (const thread of [first, second]) {
      const exact = thread.selectedText;
      const start = body.indexOf(exact);
      expect(rows.comments.find(c => c.threadId === thread.id)?.id).toBe(thread.comments[0].id);
      expect(rows.threads.find(t => t.id === thread.id)).toMatchObject({
        status: "open", anchorState: "active", currentRevisionId: next.latestRevisionId,
        selectedText: exact, normalizedStart: start, normalizedEnd: start + exact.length,
        anchorSelector: select(body, exact),
      });
      expect(rows.snapshots.find(s => s.threadId === thread.id)).toMatchObject({
        toRevisionId: next.latestRevisionId, nextAnchor: { selectedText: exact, normalizedStart: start },
      });
    }
    expect(rows.threads.find(t => t.id === first.id)?.prefixText).toBe(left);
  });
});
