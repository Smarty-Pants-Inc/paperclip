import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// The "Can retry tasks" switch on an agent's Capabilities panel saves the tasks:retry grant as the signed-in person.
// Two made-up people on a throwaway authenticated server: Ann signs up first and claims the instance (so she is also
// its instance admin), Bea joins Ann's company. Setup goes through the product's own routes as the
// signed-in person; no request is mocked and no database row is written directly.

const SCREENSHOT_DIR = path.resolve("test-results/agent-retry-switch/screenshots");
const SHOT_PREFIX = process.env.PAPERCLIP_E2E_SHOT_PREFIX ?? "run";
const runId = Date.now();
const runTag = process.env.PAPERCLIP_E2E_PORT ?? "3199";
const ann = { name: "Ann Archer", email: `ann-retry-${runTag}@example.test`, password: "retry-ann-password" };
const bea = { name: "Bea Burns", email: `bea-retry-${runTag}@example.test`, password: "retry-bea-password" };

const SENTENCE = "This agent can press Retry as the person who turned this on: at most three times a day for each task, never in a person's own chat with an agent. The work that follows runs in the name of that person or of somebody else on the task, and can use the connected apps of whoever that is. "
  + "On your main agent, this counts only if you turned it on yourself, and only until you first set \"My Smarty acts with my authority here\".";

let annContext: BrowserContext;
let beaContext: BrowserContext;
let annPage: Page;
let beaPage: Page;
let annId: string;
let beaId: string;

type Company = { id: string; issuePrefix: string };
type AgentRecord = {
  id: string;
  name: string;
  permissions?: {
    canCreateAgents?: boolean;
    canCreateSkills?: boolean;
  } | null;
  access?: {
    canAssignTasks?: boolean;
    taskAssignSource?: string;
    grants?: Array<{
      permissionKey: string;
      scope: unknown;
      grantedByUserId: string | null;
    }>;
  };
};

async function call<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await page.evaluate(async ({ method, url, data }) => {
    const response = await fetch(url, {
      method,
      credentials: "include",
      headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
    });
    return { status: response.status, text: await response.text() };
  }, { method, url, data });
  let body: unknown = null;
  try { body = result.text ? JSON.parse(result.text) : null; } catch { body = result.text; }
  return { status: result.status, body: body as T };
}

async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await call<T>(page, method, url, data);
  if (result.status >= 300) throw new Error(`${method} ${url.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${result.status}`);
  return result.body;
}

async function ensureSignedIn(page: Page, person: { name: string; email: string; password: string }) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  const signUpResponse = page.waitForResponse(
    (response) => response.url().includes("/api/auth/sign-up/email") && response.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Create Account" }).click();
  if ((await signUpResponse).status() < 300) {
    await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
    return;
  }
  // The account already exists from an earlier worker of this run: sign in through the same page.
  await page.goto("/auth");
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  const signInResponse = page.waitForResponse(
    (response) => response.url().includes("/api/auth/sign-in/email") && response.request().method() === "POST",
  );
  await page.getByRole("button", { name: "Sign In", exact: true }).click();
  expect((await signInResponse).status()).toBe(200);
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

async function shot(page: Page, name: string) {
  fs.mkdirSync(SCREENSHOT_DIR, { recursive: true });
  const file = path.join(SCREENSHOT_DIR, `${SHOT_PREFIX}-${name}.png`);
  const panel = page.getByRole("region", { name: "Capabilities" });
  if (await panel.count()) {
    await panel.screenshot({ path: file });
  } else {
    await page.screenshot({ path: file });
  }
}

async function createCompany(page: Page, label: string) {
  return ok<Company>(page, "POST", "/api/companies", { name: `TEST ${label} ${runId}` });
}

async function addBea(company: Company, humanRole: "operator" | "owner") {
  const invite = await ok<{ token: string }>(annPage, "POST", `/api/companies/${company.id}/invites`, {
    allowedJoinTypes: "human",
    humanRole,
  });
  const accepted = await call(beaPage, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
  if (accepted.status >= 300) throw new Error(`invite accept answered ${accepted.status}`);
}

async function createAgent(company: Company, name: string, role?: string, page = annPage) {
  return ok<AgentRecord>(page, "POST", `/api/companies/${company.id}/agents`, {
    name,
    ...(role ? { role } : {}),
    adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
}

async function readAgent(page: Page, company: Company, agentId: string) {
  return ok<AgentRecord>(page, "GET", `/api/agents/${agentId}?companyId=${company.id}`);
}

async function goToPermissions(page: Page, company: Company, agentId: string) {
  await page.goto(`/${company.issuePrefix}/agents/${agentId}/permissions`);
  await expect(page.getByRole("region", { name: "Capabilities" })).toBeVisible({ timeout: 45_000 });
}

function capabilitySwitch(page: Page, label: string) {
  const panel = page.getByRole("region", { name: "Capabilities" });
  return panel.getByText(label, { exact: true }).locator("xpath=../..").getByRole("switch");
}

function isPatchTo(agentId: string, suffix: string) {
  return (response: { url(): string; request(): { method(): string } }) =>
    response.request().method() === "PATCH" && response.url().includes(`/api/agents/${agentId}${suffix}`);
}

test.beforeAll(async ({ browser }: { browser: Browser }) => {
  annContext = await browser.newContext({ viewport: { width: 1280, height: 900 } });
  beaContext = await browser.newContext({ viewport: { width: 1280, height: 900 } });
  annPage = await annContext.newPage();
  beaPage = await beaContext.newPage();
  await ensureSignedIn(annPage, ann);
  const claim = await call(annPage, "POST", "/api/bootstrap/claim", {});
  expect([200, 409]).toContain(claim.status);
  await ensureSignedIn(beaPage, bea);
  annId = (await ok<{ user: { id: string } }>(annPage, "GET", "/api/auth/get-session")).user.id;
  beaId = (await ok<{ user: { id: string } }>(beaPage, "GET", "/api/auth/get-session")).user.id;
  expect(annId).toBeTruthy();
  expect(beaId).toBeTruthy();
});

test.afterAll(async () => {
  await annContext?.close();
  await beaContext?.close();
});

test("a board owner turns on 'Can retry tasks', it saves tasks:retry as them, and turning it off removes it", async () => {
  const company = await createCompany(annPage, "retry switch");
  await createAgent(company, "Owner Main");
  const target = await createAgent(company, "Retry Target");
  await goToPermissions(annPage, company, target.id);

  const retrySwitch = annPage.getByRole("switch", { name: "Can retry tasks" });
  await shot(annPage, "capabilities-before");
  await expect(retrySwitch).toBeVisible({ timeout: 20_000 });
  await expect(annPage.getByText(SENTENCE, { exact: true })).toBeVisible();
  await expect(retrySwitch).toHaveAccessibleDescription(SENTENCE);
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");

  const onSaved = annPage.waitForResponse(isPatchTo(target.id, "/permission-grants"));
  await retrySwitch.click();
  const onResponse = await onSaved;
  expect(onResponse.status()).toBe(200);
  expect(await onResponse.json()).toMatchObject({ agentId: target.id, permissionKey: "tasks:retry", enabled: true });
  await expect(retrySwitch).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });

  const grantsAfterOn = (await readAgent(annPage, company, target.id)).access?.grants ?? [];
  expect(grantsAfterOn.find((grant) => grant.permissionKey === "tasks:retry")).toMatchObject({
    permissionKey: "tasks:retry",
    scope: null,
    grantedByUserId: annId,
  });
  await shot(annPage, "capabilities-on");

  await annPage.reload();
  await expect(annPage.getByRole("region", { name: "Capabilities" })).toBeVisible({ timeout: 45_000 });
  await expect(annPage.getByRole("switch", { name: "Can retry tasks" })).toHaveAttribute("aria-checked", "true");

  const offSaved = annPage.waitForResponse(isPatchTo(target.id, "/permission-grants"));
  await annPage.getByRole("switch", { name: "Can retry tasks" }).click();
  const offResponse = await offSaved;
  expect(offResponse.status()).toBe(200);
  expect(await offResponse.json()).toMatchObject({ agentId: target.id, permissionKey: "tasks:retry", enabled: false });
  await expect(annPage.getByRole("switch", { name: "Can retry tasks" })).toHaveAttribute("aria-checked", "false", { timeout: 20_000 });

  await expect.poll(async () =>
    ((await readAgent(annPage, company, target.id)).access?.grants ?? []).some((grant) => grant.permissionKey === "tasks:retry"),
  ).toBe(false);
  await annPage.reload();
  await expect(annPage.getByRole("region", { name: "Capabilities" })).toBeVisible({ timeout: 45_000 });
  await expect(annPage.getByRole("switch", { name: "Can retry tasks" })).toHaveAttribute("aria-checked", "false");
});

test("it is on for a grant that a person saved without a scope: one with a scope is off, one with an empty scope is on", async () => {
  const company = await createCompany(annPage, "retry scope");
  await createAgent(company, "Owner Main", "ceo");
  // An agent that joins by invitation can bring a grant with a scope.
  const invited = async (name: string, scope: Record<string, unknown>) => {
    const invite = await ok<{ token: string }>(annPage, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "agent",
      defaultsPayload: { agent: { grants: [{ permissionKey: "tasks:retry", scope }] } },
    });
    const joined = await ok<{ id: string }>(annPage, "POST", `/api/invites/${invite.token}/accept`, {
      requestType: "agent", agentName: name, adapterType: "process", agentDefaultsPayload: { command: process.execPath, args: ["-e", "process.exit(0)"] },
    });
    const approved = await ok<{ createdAgentId: string }>(annPage, "POST", `/api/companies/${company.id}/join-requests/${joined.id}/approve`, {});
    return approved.createdAgentId;
  };
  const savedGrants = async (agentId: string) => ((await readAgent(annPage, company, agentId)).access?.grants ?? [])
    .filter((grant) => grant.permissionKey === "tasks:retry").map(({ scope, grantedByUserId }) => ({ scope, grantedByUserId }));
  const retrySwitch = annPage.getByRole("switch", { name: "Can retry tasks" });

  const empty = await invited("Empty Scope", {});
  expect(await savedGrants(empty)).toEqual([{ scope: {}, grantedByUserId: annId }]);
  await goToPermissions(annPage, company, empty);
  await expect(retrySwitch).toHaveAttribute("aria-checked", "true");

  const scope = { projectId: "11111111-1111-4111-8111-111111111111" };
  const scoped = await invited("One Project", scope);
  expect(await savedGrants(scoped)).toEqual([{ scope, grantedByUserId: annId }]);
  await goToPermissions(annPage, company, scoped);
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");
  // Turning it on saves the grant that counts.
  const saved = annPage.waitForResponse(isPatchTo(scoped, "/permission-grants"));
  await retrySwitch.click();
  expect((await saved).status()).toBe(200);
  await expect(retrySwitch).toHaveAttribute("aria-checked", "true");
  expect(await savedGrants(scoped)).toEqual([{ scope: null, grantedByUserId: annId }]);
});

test("if somebody else had turned it on, turning it off and on again makes it the signed-in person's", async () => {
  const company = await createCompany(annPage, "retry other person");
  await addBea(company, "owner");
  await createAgent(company, "Owner Main");
  const target = await createAgent(company, "Shared Target");
  const grantor = async () => (await readAgent(annPage, company, target.id)).access?.grants
    ?.find((grant) => grant.permissionKey === "tasks:retry")?.grantedByUserId ?? null;
  const press = async (page: Page, expected: "true" | "false") => {
    const retrySwitch = page.getByRole("switch", { name: "Can retry tasks" });
    const saved = page.waitForResponse(isPatchTo(target.id, "/permission-grants"));
    await retrySwitch.click();
    expect((await saved).status()).toBe(200);
    await expect(retrySwitch).toHaveAttribute("aria-checked", expected);
  };

  await goToPermissions(beaPage, company, target.id);
  await press(beaPage, "true");
  expect(await grantor()).toBe(beaId);
  await goToPermissions(annPage, company, target.id);
  await expect(annPage.getByRole("switch", { name: "Can retry tasks" })).toHaveAttribute("aria-checked", "true");
  await press(annPage, "false");
  expect(await grantor()).toBeNull();
  await press(annPage, "true");
  expect(await grantor()).toBe(annId);
});

test("on the signed-in person's own main agent only their own grant shows, and it is greyed out once they have set their switch", async () => {
  const company = await createCompany(annPage, "retry own main");
  await addBea(company, "owner");
  await createAgent(company, "Ann Main");
  const beaMain = await createAgent(company, "Bea Main", undefined, beaPage);
  expect(await ok(beaPage, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: beaMain.id });
  const grantor = async () => (await readAgent(beaPage, company, beaMain.id)).access?.grants
    ?.find((grant) => grant.permissionKey === "tasks:retry")?.grantedByUserId ?? null;
  const retrySwitch = beaPage.getByRole("switch", { name: "Can retry tasks" });

  // Ann, an instance admin, saved it: on Bea's main agent that counts for nothing, so Bea sees it off.
  await ok(annPage, "PATCH", `/api/agents/${beaMain.id}/permission-grants`, { permissionKey: "tasks:retry", enabled: true });
  expect(await grantor()).toBe(annId);
  await goToPermissions(beaPage, company, beaMain.id);
  await expect(retrySwitch).toBeEnabled();
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");
  await shot(beaPage, "own-main-somebody-elses");
  // One press saves it as Bea's own.
  const saved = beaPage.waitForResponse(isPatchTo(beaMain.id, "/permission-grants"));
  await retrySwitch.click();
  expect((await saved).status()).toBe(200);
  await expect(retrySwitch).toHaveAttribute("aria-checked", "true");
  expect(await grantor()).toBe(beaId);

  // Bea sets her own switch, on and off again: the grant is still saved, and the page says that it no longer counts.
  const authority = beaPage.getByRole("switch", { name: "My Smarty acts with my authority here" });
  for (const checked of ["true", "false"]) {
    await beaPage.goto(`/${company.issuePrefix}/agents/${beaMain.id}/instructions`);
    const set = beaPage.waitForResponse((response) => response.request().method() === "PUT" && response.url().endsWith("/primary-agent/me/answers"));
    await authority.click();
    expect((await set).status()).toBe(200);
    await expect(authority).toHaveAttribute("aria-checked", checked);
    await goToPermissions(beaPage, company, beaMain.id);
    await expect(retrySwitch).toBeDisabled();
    await expect(retrySwitch).toHaveAttribute("aria-checked", "false");
    expect(await grantor()).toBe(beaId);
  }
  await shot(beaPage, "own-main-greyed-out");
});

test("the three existing capability switches keep their behavior", async () => {
  const company = await createCompany(annPage, "existing switches");
  const target = await createAgent(company, "Existing Switches");
  await goToPermissions(annPage, company, target.id);

  for (const label of ["Can create new agents", "Can create/import skills", "Can assign tasks"]) {
    await expect(annPage.getByRole("region", { name: "Capabilities" }).getByText(label, { exact: true })).toBeVisible();
  }
  await expect(capabilitySwitch(annPage, "Can create new agents")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can create/import skills")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toBeDisabled();

  const skillsOffSaved = annPage.waitForResponse(isPatchTo(target.id, "/permissions"));
  await capabilitySwitch(annPage, "Can create/import skills").click();
  expect((await skillsOffSaved).status()).toBe(200);
  await expect(capabilitySwitch(annPage, "Can create/import skills")).toHaveAttribute("aria-checked", "false");
  expect((await readAgent(annPage, company, target.id)).permissions?.canCreateSkills).toBe(false);

  await annPage.reload();
  await expect(annPage.getByRole("region", { name: "Capabilities" })).toBeVisible({ timeout: 45_000 });
  await expect(capabilitySwitch(annPage, "Can create new agents")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can create/import skills")).toHaveAttribute("aria-checked", "false");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toBeDisabled();

  const skillsOnSaved = annPage.waitForResponse(isPatchTo(target.id, "/permissions"));
  await capabilitySwitch(annPage, "Can create/import skills").click();
  expect((await skillsOnSaved).status()).toBe(200);
  await expect(capabilitySwitch(annPage, "Can create/import skills")).toHaveAttribute("aria-checked", "true");
  expect((await readAgent(annPage, company, target.id)).permissions?.canCreateSkills).toBe(true);

  const createOffSaved = annPage.waitForResponse(isPatchTo(target.id, "/permissions"));
  await capabilitySwitch(annPage, "Can create new agents").click();
  expect((await createOffSaved).status()).toBe(200);
  await expect(capabilitySwitch(annPage, "Can create new agents")).toHaveAttribute("aria-checked", "false");
  const afterCreateOff = await readAgent(annPage, company, target.id);
  expect(afterCreateOff.permissions?.canCreateAgents).toBe(false);
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toBeEnabled();

  const createOnSaved = annPage.waitForResponse(isPatchTo(target.id, "/permissions"));
  await capabilitySwitch(annPage, "Can create new agents").click();
  expect((await createOnSaved).status()).toBe(200);
  await expect(capabilitySwitch(annPage, "Can create new agents")).toHaveAttribute("aria-checked", "true");
  const afterCreateOn = await readAgent(annPage, company, target.id);
  expect(afterCreateOn.permissions?.canCreateAgents).toBe(true);
  expect(afterCreateOn.access?.grants?.some((grant) => grant.permissionKey === "tasks:assign")).toBe(true);
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toHaveAttribute("aria-checked", "true");
  await expect(capabilitySwitch(annPage, "Can assign tasks")).toBeDisabled();
});

test("a person who may not grant the retry capability gets the server refusal shown", async () => {
  const company = await createCompany(annPage, "retry refusal");
  await addBea(company, "operator");
  await createAgent(company, "Owner Main");
  const target = await createAgent(company, "Shared Target");
  await goToPermissions(beaPage, company, target.id);

  const direct = await call<{ error?: string }>(beaPage, "PATCH", `/api/agents/${target.id}/permission-grants`, {
    permissionKey: "tasks:retry",
    enabled: true,
  });
  expect(direct.status).toBe(403);
  expect(direct.body.error).toContain("Missing permission: users:manage_permissions");
  expect((await readAgent(annPage, company, target.id)).access?.grants ?? [])
    .not.toContainEqual(expect.objectContaining({ permissionKey: "tasks:retry" }));

  const retrySwitch = beaPage.getByRole("switch", { name: "Can retry tasks" });
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");
  const refused = beaPage.waitForResponse(isPatchTo(target.id, "/permission-grants"));
  await retrySwitch.click();
  expect((await refused).status()).toBe(403);
  await expect(beaPage.getByText("Missing permission: users:manage_permissions").first()).toBeVisible();
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");
});

test("another person's main agent keeps its owner-only refusal for the retry switch", async () => {
  const company = await createCompany(annPage, "owner only");
  // An owner of the company may manage permissions, but not those of another person's main agent.
  await addBea(company, "owner");
  const annMain = await createAgent(company, "Ann Main");
  await createAgent(company, "Shared Target");
  expect(await ok(annPage, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: annMain.id });

  await goToPermissions(beaPage, company, annMain.id);

  const direct = await call<{ error?: string }>(beaPage, "PATCH", `/api/agents/${annMain.id}/permission-grants`, {
    permissionKey: "tasks:retry",
    enabled: true,
  });
  expect(direct.status).toBe(403);
  expect(direct.body.error).toMatch(/Only its owner or an instance admin/i);
  expect((await readAgent(annPage, company, annMain.id)).access?.grants ?? [])
    .not.toContainEqual(expect.objectContaining({ permissionKey: "tasks:retry" }));

  const createSwitch = capabilitySwitch(beaPage, "Can create new agents");
  const existingRefused = beaPage.waitForResponse(isPatchTo(annMain.id, "/permissions"));
  await createSwitch.click();
  expect((await existingRefused).status()).toBe(403);
  await expect(beaPage.getByText(/Only its owner or an instance admin/i).first()).toBeVisible();

  const retrySwitch = beaPage.getByRole("switch", { name: "Can retry tasks" });
  const refused = beaPage.waitForResponse(isPatchTo(annMain.id, "/permission-grants"));
  await retrySwitch.click();
  expect((await refused).status()).toBe(403);
  await expect(beaPage.getByText(/Only its owner or an instance admin/i).first()).toBeVisible();
  await expect(retrySwitch).toHaveAttribute("aria-checked", "false");

  await ok(annPage, "PATCH", `/api/agents/${annMain.id}/permission-grants`, { permissionKey: "tasks:retry", enabled: true });
  const ownerGrants = (await readAgent(annPage, company, annMain.id)).access?.grants ?? [];
  expect(ownerGrants.find((grant) => grant.permissionKey === "tasks:retry")).toMatchObject({
    permissionKey: "tasks:retry",
    scope: null,
    grantedByUserId: annId,
  });
  await ok(annPage, "PATCH", `/api/agents/${annMain.id}/permission-grants`, { permissionKey: "tasks:retry", enabled: false });
  expect((await readAgent(annPage, company, annMain.id)).access?.grants ?? [])
    .not.toContainEqual(expect.objectContaining({ permissionKey: "tasks:retry" }));
});
