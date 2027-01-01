import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startServer, type Server } from "./helpers/moved-task-server.js";

const png = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
  "base64",
);

describe("company logo changes on the running server", () => {
  let server: Server;
  let company: string;
  let ceo: string;

  async function agentKey(role: "ceo" | "engineer") {
    const agent = await server.api<{ id: string }>("create agent", "POST", `${company}/agents`, {
      name: `Test ${role}`, role, adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: false } },
    });
    const key = await server.api<{ token: string }>("create key", "POST", `/agents/${agent.id}/keys`, { name: "test" });
    return key.token;
  }

  beforeAll(async () => {
    server = await startServer();
    const { id } = await server.api<{ id: string }>("create company", "POST", "/companies", { name: "Design studio" });
    company = `/companies/${id}`;
    ceo = await agentKey("ceo");
  }, 360_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  // Uploads and reads use the local board; the agent sends its own authenticated updates.
  async function upload(path: string) {
    const form = new FormData();
    form.append("file", new Blob([png], { type: "image/png" }), "sample.png");
    const response = await fetch(`${server.base}/api${company}/${path}`, { method: "POST", body: form });
    expect(response.status).toBe(201);
    const file = await response.json();
    expect(file.assetId).toBeTruthy();
    return file;
  }

  function patch(key: string, logoAssetId: string | null, suffix: string) {
    return fetch(`${server.base}/api${company}${suffix}`, {
      method: "PATCH",
      headers: { authorization: `Bearer ${key}`, "content-type": "application/json" },
      body: JSON.stringify({ logoAssetId }),
    });
  }

  async function setLogo(assetId: string | null, suffix = "/branding") {
    const response = await patch(ceo, assetId, suffix);
    expect(response.status).toBe(200);
    expect((await response.json()).logoAssetId).toBe(assetId);
  }

  it.each(["replace", "clear"])("keeps the original task file on %s", async (change) => {
    const issue = await server.api<{ id: string }>("create task", "POST", `${company}/issues`, {
      title: "Review artwork", status: "backlog",
    });
    const file = await upload(`issues/${issue.id}/attachments`);
    await setLogo(file.assetId);
    if (change === "replace") await setLogo((await upload("logo")).assetId, "");
    else await setLogo(null);

    const files = await server.api("list attachments", "GET", `/issues/${issue.id}/attachments`);
    expect(files).toContainEqual(expect.objectContaining({ id: file.id, assetId: file.assetId }));
    const content = await fetch(`${server.base}${file.contentPath}`);
    expect(content.status).toBe(200);
    expect(Buffer.from(await content.arrayBuffer())).toEqual(png);
  });

  it("removes the old logo when nothing else uses it", async () => {
    const { assetId } = await upload("logo");
    const url = `${server.base}/api/assets/${assetId}/content`;
    await setLogo(assetId);
    expect((await fetch(url)).status).toBe(200);
    await setLogo(null);
    expect((await fetch(url)).status).toBe(404);
  });

  it("still refuses branding changes from an engineer", async () => {
    const response = await patch(await agentKey("engineer"), (await upload("logo")).assetId, "/branding");
    expect(response.status).toBe(403);
  });
});
