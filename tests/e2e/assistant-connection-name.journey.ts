import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

// Fork spec. A person names the connection of an assistant. From then on the activity page tells which connection or
// which personal key made a change, and it doesn't take a name that the assistant gave itself for the person's own.
// Real server, real accounts, real browser; the assistant is an HTTP client that signs in as real ones do.
// Run: pnpm exec playwright test --config tests/e2e/playwright-assistant-connection-name.config.ts
const DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code";

async function ok<T = any>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.url()} ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** Connects an assistant that calls itself `clientName`. The person approves it with the code it shows. */
async function connect(assistant: APIRequestContext, person: APIRequestContext, baseURL: string, companyId: string, clientName: string) {
  const resource = `${baseURL}/mcp/paperclip`;
  const { client_id } = await ok(await assistant.post("/mcp/oauth/register", { data: {
    client_name: clientName, redirect_uris: [], grant_types: [DEVICE_GRANT, "refresh_token"], response_types: [],
  } }));
  const device = await ok(await assistant.post("/mcp/oauth/device_authorization", { data: {
    client_id, resource, scope: "paperclip:read paperclip:write offline_access", company_id: companyId,
  } }));
  await ok(await person.post("/api/mcp/device/consent", { data: {
    userCode: device.user_code, decision: "approve", companyId, allowWrites: true,
  } }));
  const { access_token } = await ok(await assistant.post("/mcp/oauth/token", { data: {
    client_id, resource, grant_type: DEVICE_GRANT, device_code: device.device_code,
  } }));
  return async (name: string, args: Record<string, unknown>) => {
    const answer = await assistant.post("/mcp/paperclip", {
      headers: { Authorization: `Bearer ${access_token}`, Accept: "application/json, text/event-stream" },
      data: { jsonrpc: "2.0", id: randomUUID(), method: "tools/call", params: { name, arguments: { companyId, ...args } } },
    });
    expect(answer.ok(), await answer.text()).toBe(true);
  };
}

test("a person names an assistant's connection, and activity tells what made each change", async ({ page, playwright, baseURL }, info) => {
  const run = randomUUID().slice(0, 8);
  const person = page.request;
  const origin = { Origin: baseURL! };
  const assistant = await playwright.request.newContext({ baseURL });
  await ok(await person.post("/api/auth/sign-up/email", { headers: origin, data: {
    name: "Ada Example", email: `ada-${run}@example.test`, password: randomUUID(),
  } }));
  await ok(await person.post("/api/bootstrap/claim", { headers: origin }));
  const as = { post: (url: string, options: object) => person.post(url, { headers: origin, ...options }) } as APIRequestContext;
  const company = await ok(await as.post("/api/companies", { data: { name: `Acorn ${run}` } }));
  const task = await ok(await as.post(`/api/companies/${company.id}/issues`, { data: { title: "Water the plants", status: "backlog" } }));
  const key = await ok(await as.post("/api/board-api-keys", { data: { name: "Build key", companyId: company.id } }));

  // Without an assistant there is nothing to name.
  await page.setViewportSize({ width: 1280, height: 900 });
  await page.goto(`/${company.issuePrefix}/apps/assistant-connection`);
  await expect(page.getByRole("heading", { name: "Assistant Connection (MCP)" })).toBeVisible();
  await expect(page.getByLabel("Connection name")).toHaveCount(0);

  const harbor = await connect(assistant, as, baseURL!, company.id, "Notes desktop");
  await page.reload();
  const field = page.getByLabel("Connection name");
  const save = page.getByRole("button", { name: "Save name" });
  await expect(field).toHaveAttribute("placeholder", "No name yet");
  await expect(save).toBeDisabled();
  await field.fill("Harbor desk");
  await save.click();
  await expect(save).toBeDisabled();
  await page.reload();
  await expect(field).toHaveValue("Harbor desk");
  await page.screenshot({ path: info.outputPath("named-desktop.png"), fullPage: true });

  // The second assistant calls itself what the first connection's line looks like.
  const pretender = await connect(assistant, as, baseURL!, company.id, "“Harbor desk” (Notes desktop)");
  await harbor("paperclip_add_comment", { taskId: task.id, body: "From the harbor", requestId: randomUUID() });
  await pretender("paperclip_add_comment", { taskId: task.id, body: "From elsewhere", requestId: randomUUID() });
  await ok(await assistant.patch(`/api/issues/${task.id}`, { headers: { Authorization: `Bearer ${key.token}` }, data: { title: "Water the roses" } }));
  // A refused call is a call as well. The line tells its answer.
  const refused = await assistant.patch(`/api/issues/${task.id}`, { headers: { Authorization: `Bearer ${key.token}` }, data: { status: "no such status" } });
  expect(refused.status()).toBe(400);

  for (const [name, size] of [["desktop", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
    await page.setViewportSize(size);
    await page.goto(`/${company.issuePrefix}/activity`);
    await expect(page.getByText("through “Harbor desk” (Notes desktop), called paperclip_add_comment", { exact: true })).toBeVisible();
    await expect(page.getByText("through an unnamed connection (“Harbor desk” (Notes desktop)), called paperclip_add_comment", { exact: true })).toBeVisible();
    await expect(page.getByText("with key “Build key”, called PATCH /api/issues/:id: 200", { exact: true })).toBeVisible();
    await expect(page.getByText("with key “Build key”, called PATCH /api/issues/:id: 400", { exact: true })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
    await page.screenshot({ path: info.outputPath(`activity-${name}.png`), fullPage: true });
    await page.goto(`/${company.issuePrefix}/apps/assistant-connection`);
    await expect(field).toHaveCount(2);
    for (const input of await field.all()) {
      const box = (await input.boundingBox())!;
      expect(box.x + box.width).toBeLessThanOrEqual(size.width);
    }
    await page.screenshot({ path: info.outputPath(`connections-${name}.png`), fullPage: true });
  }
  await assistant.dispose();
});
