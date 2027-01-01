import { heartbeatRuns } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { workProductService } from "../services/work-products.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("work product ownership on the running server", () => {
  let server: Server;
  let companyId: string;
  let taskId: string;
  type Actor = { key: string; runId: string };
  let author: Actor;
  let editor: Actor;

  async function agent(name: string): Promise<Actor> {
    const agentId = await processAgent(server, companyId, name, "echo worked");
    const key = (await server.api<Json>("create key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
    expect(key).toBeTruthy();
    // Only the run history is seeded; the real API attributes each new product to its authenticated creator.
    const [run] = await server.db.insert(heartbeatRuns).values({
      companyId, agentId, issueId: taskId, scopeKind: "issue", status: "succeeded",
    }).returning({ id: heartbeatRuns.id });
    return { key, runId: run!.id };
  }

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Work products" })).id;
    taskId = (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title: "Report", status: "backlog" })).id;
    author = await agent("Author");
    editor = await agent("Editor");
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  async function request(method: string, path: string, actor?: Actor, data?: Json) {
    const response = await fetch(`${server.base}/api${path}`, {
      method, headers: {
        "content-type": "application/json",
        ...(actor ? { authorization: `Bearer ${actor.key}`, "x-paperclip-run-id": actor.runId } : {}),
      },
      body: JSON.stringify(data),
    });
    return { status: response.status, body: await response.json() as Json };
  }
  async function create(actor?: Actor) {
    const result = await request("POST", `/issues/${taskId}/work-products`, actor, {
      type: "document", provider: "test", title: "Original",
    });
    expect(result.status, result.body.error).toBe(201);
    expect(result.body.createdByRunId).toBe(actor?.runId ?? null);
    return result.body;
  }
  const read = async (id: string) => (await server.api<Json[]>("products", "GET", `/issues/${taskId}/work-products`))
    .find(row => row.id === id);
  async function unchanged(product: Json) {
    expect(await read(product.id)).toMatchObject({
      title: product.title, createdByRunId: product.createdByRunId, updatedAt: product.updatedAt,
    });
    const activity = await server.api<Json[]>("activity", "GET", `/issues/${taskId}/activity`);
    expect(activity.filter(row => row.details?.workProductId === product.id &&
      ["issue.work_product_deleted", "issue.work_product_updated"].includes(row.action))).toHaveLength(0);
  }

  it.each(["another agent", "no recorded run"])("keeps the product with %s", async maker => {
    const product = await create(maker === "another agent" ? author : undefined);
    const result = await request("DELETE", `/work-products/${product.id}`, editor);
    expect(result.status, result.body.error).toBe(403);
    expect(result.body.details.code).toBe("work_product_kept");
    expect(result.body.error).toContain("a person can remove it");
    await unchanged(product);
  });

  it("refuses an agent's change of maker before applying any of the patch", async () => {
    const product = await create(author);
    const result = await request("PATCH", `/work-products/${product.id}`, editor, {
      createdByRunId: editor.runId, title: "Changed",
    });
    expect(result.status, result.body.error).toBe(403);
    expect(result.body.details.code).toBe("work_product_creator_kept");
    await unchanged(product);
  });

  it("allows ordinary edits and lets the original agent delete without a current run", async () => {
    const product = await create(author);
    const path = `/work-products/${product.id}`;
    const edit = await request("PATCH", path, editor, { title: "Revised" });
    expect(edit.status, edit.body.error).toBe(200);
    expect(edit.body.createdByRunId).toBe(author.runId);
    const removed = await request("DELETE", path, { ...author, runId: "" });
    expect(removed.status, removed.body.error).toBe(200);
    expect(await read(product.id)).toBeUndefined();
  });

  it("keeps board edits and deletes, and server-initiated deletes", async () => {
    const product = await create();
    const path = `/work-products/${product.id}`;
    const edit = await request("PATCH", path, undefined, { createdByRunId: editor.runId });
    expect(edit.status, edit.body.error).toBe(200);
    expect(edit.body.createdByRunId).toBe(editor.runId);
    expect((await request("DELETE", path)).status).toBe(200);
    expect(await read(product.id)).toBeUndefined();
    const internal = await create();
    expect((await workProductService(server.db).remove(internal.id))?.id).toBe(internal.id);
    expect(await read(internal.id)).toBeUndefined();
  });
});
