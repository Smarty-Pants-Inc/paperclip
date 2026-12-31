import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { assets } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// An agent must not erase a file that a person put on a task. These tests start the real server as its own process and act on it
// through its HTTP API: a person as the local board, the agent with its own API key. The one row written directly is the uploader of a
// file that came in by mail or chat, because no route of this server receives those here.
// Before the change, the cases marked RED fail: the server answers 200 and the file is gone.
const support = await getEmbeddedPostgresTestSupport();
const FILE = "april,42\n";

describe.skipIf(!support.supported)("an agent's delete of a task's file, on the running server", () => {
  let server: Server;
  let companyId: string;
  let taskId: string;
  let agentKey: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "File delete" })).id;
    const agentId = await processAgent(server, companyId, "Tidy agent", "echo worked");
    agentKey = (await server.api<Json>("create agent key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
    // No assignee and in the backlog: nothing on it starts a run.
    taskId = (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title: "April figures", status: "backlog" })).id;
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const as = (who: "agent" | "person"): Record<string, string> => who === "agent" ? { authorization: `Bearer ${agentKey}` } : {};
  async function attach(who: "agent" | "person") {
    const form = new FormData();
    form.append("file", new Blob([FILE], { type: "text/plain" }), "april.txt");
    const response = await fetch(`${server.base}/api/companies/${companyId}/issues/${taskId}/attachments`, { method: "POST", headers: as(who), body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return await response.json() as Json;
  }
  async function remove(who: "agent" | "person", fileId: string) {
    const response = await fetch(`${server.base}/api/attachments/${fileId}`, { method: "DELETE", headers: as(who) });
    return { status: response.status, body: await response.json() as Json };
  }
  async function read(fileId: string) {
    const response = await fetch(`${server.base}/api/attachments/${fileId}/content`);
    return response.status === 200 ? await response.text() : response.status;
  }
  const removals = async (fileId: string) => (await server.api<Json[]>("read activity", "GET", `/issues/${taskId}/activity`))
    .filter((row) => row.action === "issue.attachment_removed" && row.details?.attachmentId === fileId).length;

  async function expectKept(fileId: string) {
    const refused = await remove("agent", fileId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body.details).toEqual({ code: "person_file_kept" });
    expect(refused.body.error).toContain("A person can remove it");
    expect(await read(fileId)).toBe(FILE);
    expect(await removals(fileId)).toBe(0);
  }

  it("RED on base: refuses to delete a file that a person uploaded, and the file can still be read", async () => {
    await expectKept((await attach("person")).id);
  }, 60_000);

  it("RED on base: refuses to delete a file with no uploader on record, as mail and chat leave it", async () => {
    const file = await attach("person");
    expect(file.assetId).toBeTruthy();
    await server.db.update(assets).set({ createdByUserId: null }).where(eq(assets.id, file.assetId));
    await expectKept(file.id);
  }, 60_000);

  it("control: an agent can still delete a file that an agent made", async () => {
    const file = await attach("agent");
    const deleted = await remove("agent", file.id);
    expect(deleted.status, JSON.stringify(deleted.body)).toBe(200);
    expect(await read(file.id)).toBe(404);
    expect(await removals(file.id)).toBe(1);
  }, 60_000);

  it("control: a person can still delete a file of a person and of an agent", async () => {
    for (const who of ["person", "agent"] as const) {
      const file = await attach(who);
      const deleted = await remove("person", file.id);
      expect(deleted.status, JSON.stringify(deleted.body)).toBe(200);
      expect(await read(file.id)).toBe(404);
    }
  }, 60_000);
});
