import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect, type APIRequestContext, type APIResponse } from "@playwright/test";

test.setTimeout(150_000);

const TOGGLE = "Can retry its tasks";
const HELP = "Retries run with your authority.";
const SHOTS = path.resolve("test-results/agent-retry-permission");

async function json<T = any>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json() as Promise<T>;
}

async function setup(request: APIRequestContext) {
  const company = await json<{ id: string; issuePrefix: string }>(
    await request.post("/api/companies", {
      data: { name: `Retry permission ${Date.now()}-${Math.random().toString(16).slice(2, 8)}` },
    }),
  );
  const agent = await json<{ id: string; name: string }>(
    await request.post(`/api/companies/${company.id}/agents`, {
      data: {
        name: "Retry permission target",
        role: "engineer",
        adapterType: "process",
        adapterConfig: { command: "true" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
      },
    }),
  );
  return {
    companyId: company.id,
    agentId: agent.id,
    url: `/${company.issuePrefix}/agents/${agent.id}/permissions`,
  };
}

async function sessionUserId(request: APIRequestContext) {
  const session = await json<{ user: { id: string } }>(await request.get("/api/auth/get-session"));
  return session.user.id;
}

async function retryGrants(request: APIRequestContext, agentId: string) {
  const detail = await json<{ access?: { grants?: Array<Record<string, unknown>> } }>(
    await request.get(`/api/agents/${agentId}`),
  );
  return (detail.access?.grants ?? []).filter((grant) => grant.permissionKey === "tasks:retry");
}

async function withSql<T>(work: (sql: any) => Promise<T>) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    return await work(sql);
  } finally {
    await sql.end();
  }
}

test("the Permissions screen grants and revokes tasks:retry as the signed-in user", async ({ page, request }) => {
  const f = await setup(request);
  const userId = await sessionUserId(request);
  const calls: Array<Record<string, unknown>> = [];
  page.on("request", (event) => {
    const url = new URL(event.url());
    if (event.method() === "PATCH" && url.pathname === `/api/agents/${f.agentId}/permission-grants`) {
      calls.push(event.postDataJSON());
    }
  });

  await page.goto(f.url);
  await expect(page.getByRole("heading", { name: "Capabilities", exact: true })).toBeVisible({ timeout: 45_000 });
  const toggle = page.getByRole("switch", { name: TOGGLE });
  await expect(toggle).toBeVisible();
  await expect(toggle).toHaveAttribute("aria-checked", "false");
  await expect(page.getByText(HELP, { exact: true })).toBeVisible();
  expect(await retryGrants(request, f.agentId)).toEqual([]);

  await toggle.click();
  await expect(toggle).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });
  await expect.poll(() => calls).toContainEqual({ permissionKey: "tasks:retry", enabled: true });
  await expect.poll(() => retryGrants(request, f.agentId)).toEqual([
    expect.objectContaining({ permissionKey: "tasks:retry", grantedByUserId: userId, scope: null }),
  ]);
  fs.mkdirSync(SHOTS, { recursive: true });
  await toggle.scrollIntoViewIfNeeded();
  await page.screenshot({ path: path.join(SHOTS, "permissions-retry-on.png"), fullPage: true });

  await page.reload();
  await expect(page.getByRole("heading", { name: "Capabilities", exact: true })).toBeVisible({ timeout: 45_000 });
  const reloadedToggle = page.getByRole("switch", { name: TOGGLE });
  await expect(reloadedToggle).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });

  await reloadedToggle.click();
  await expect(reloadedToggle).toHaveAttribute("aria-checked", "false", { timeout: 20_000 });
  await expect.poll(() => calls).toContainEqual({ permissionKey: "tasks:retry", enabled: false });
  await expect.poll(() => retryGrants(request, f.agentId)).toEqual([]);
  await reloadedToggle.scrollIntoViewIfNeeded();
  await page.screenshot({ path: path.join(SHOTS, "permissions-retry-off.png"), fullPage: true });
});

test("the CLI grant route's stored grant appears only for its granting user", async ({ page, request }) => {
  const f = await setup(request);
  const userId = await sessionUserId(request);

  // The CLI's `agent permission:grant` calls this same route.
  const granted = await json<Record<string, unknown>>(
    await request.patch(`/api/agents/${f.agentId}/permission-grants`, {
      data: { permissionKey: "tasks:retry", enabled: true },
    }),
  );
  expect(granted).toMatchObject({ agentId: f.agentId, permissionKey: "tasks:retry", enabled: true });
  await expect.poll(() => retryGrants(request, f.agentId)).toEqual([
    expect.objectContaining({ permissionKey: "tasks:retry", grantedByUserId: userId, scope: null }),
  ]);

  await page.goto(f.url);
  await expect(page.getByRole("heading", { name: "Capabilities", exact: true })).toBeVisible({ timeout: 45_000 });
  const toggle = page.getByRole("switch", { name: TOGGLE });
  await expect(toggle).toHaveAttribute("aria-checked", "true");

  // A grant someone else saved, or one with no person on record, never appears as the signed-in user's authority.
  for (const grantor of ["another-person", null]) {
    const other = await setup(request);
    await withSql((sql) => sql`
      insert into principal_permission_grants
        (company_id, principal_type, principal_id, permission_key, scope, granted_by_user_id)
      values
        (${other.companyId}, 'agent', ${other.agentId}, 'tasks:retry', null, ${grantor})
    `);
    expect(await retryGrants(request, other.agentId)).toEqual([
      expect.objectContaining({ permissionKey: "tasks:retry", grantedByUserId: grantor }),
    ]);
    await page.goto(other.url);
    await expect(page.getByRole("heading", { name: "Capabilities", exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(page.getByRole("switch", { name: TOGGLE })).toHaveAttribute("aria-checked", "false");
  }

  // The CLI's `agent permission:revoke` route still removes the stored grant.
  await json(
    await request.patch(`/api/agents/${f.agentId}/permission-grants`, {
      data: { permissionKey: "tasks:retry", enabled: false },
    }),
  );
  await expect.poll(() => retryGrants(request, f.agentId)).toEqual([]);
});

test("an agent-authenticated call to the permission-grants route is refused and changes no grant", async ({ request }) => {
  const f = await setup(request);
  const key = await json<{ token: string }>(
    await request.post(`/api/agents/${f.agentId}/keys`, { data: { name: "retry permission proof" } }),
  );
  const route = `/api/agents/${f.agentId}/permission-grants`;
  const asAgent = (enabled: boolean) =>
    request.fetch(route, {
      method: "PATCH",
      data: { permissionKey: "tasks:retry", enabled },
      headers: { Authorization: `Bearer ${key.token}` },
      failOnStatusCode: false,
    });

  const grantRefusal = await asAgent(true);
  expect(grantRefusal.status(), await grantRefusal.text()).toBe(403);
  expect(await retryGrants(request, f.agentId)).toEqual([]);

  await json(await request.patch(route, { data: { permissionKey: "tasks:retry", enabled: true } }));
  const revokeRefusal = await asAgent(false);
  expect(revokeRefusal.status(), await revokeRefusal.text()).toBe(403);
  expect(await retryGrants(request, f.agentId)).toEqual([
    expect.objectContaining({ permissionKey: "tasks:retry", grantedByUserId: "local-board" }),
  ]);
});
