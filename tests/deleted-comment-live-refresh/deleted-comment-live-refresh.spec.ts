// Fork-only: two signed-in people on one task; a comment deleted by its author
// must leave the other person's open page without a reload.
// Run against an authenticated server (see README.md in this folder).
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type Page } from "@playwright/test";

const BASE = process.env.PAPERCLIP_E2E_BASE_URL ?? "http://127.0.0.1:3105";
const DATA_DIR = process.env.PAPERCLIP_E2E_DATA_DIR ?? process.env.PAPERCLIP_HOME;
const CONFIG_PATH = process.env.PAPERCLIP_E2E_CONFIG_PATH ?? path.resolve(process.cwd(), ".paperclip/config.json");
const BOOTSTRAP_SCRIPT_PATH = path.resolve(process.cwd(), "packages/db/scripts/create-auth-bootstrap-invite.ts");

type HumanUser = { name: string; email: string; password: string };
type SessionJsonResponse<T> = { ok: boolean; status: number; text: string; json: T | null };

const runId = Date.now();
const ownerUser: HumanUser = { name: "Owner User", email: `owner-${runId}@paperclip.local`, password: "paperclip-owner-password" };
const invitedUser: HumanUser = { name: "Invited User", email: `invitee-${runId}@paperclip.local`, password: "paperclip-invited-password" };

function createBootstrapInvite() {
  if (!DATA_DIR) throw new Error("PAPERCLIP_E2E_DATA_DIR or PAPERCLIP_HOME is required for authenticated bootstrap tests");
  if (!existsSync(CONFIG_PATH)) throw new Error(`Authenticated bootstrap config not found at ${CONFIG_PATH}`);
  return execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm",
    ["--filter", "@paperclipai/db", "exec", "tsx", BOOTSTRAP_SCRIPT_PATH, "--config", CONFIG_PATH, "--base-url", BASE],
    { cwd: process.cwd(), env: { ...process.env, FORCE_COLOR: "0", NO_COLOR: "1", PAPERCLIP_HOME: DATA_DIR },
      encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
}

async function signUp(page: Page, user: HumanUser) {
  await page.goto(`${BASE}/auth`);
  await expect(page.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible();
  await page.getByRole("button", { name: "Create one" }).click();
  await expect(page.getByRole("heading", { name: "Create your Paperclip account" })).toBeVisible();
  await page.getByLabel("Name").fill(user.name);
  await page.getByLabel("Email").fill(user.email);
  await page.getByLabel("Password").fill(user.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 20_000 });
}

async function sessionJsonRequest<T>(page: Page, url: string, options: { method?: string; data?: unknown } = {}) {
  return page.evaluate(async ({ url: targetUrl, method, data }) => {
    const response = await fetch(targetUrl, { method, credentials: "include",
      headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data) });
    const text = await response.text();
    let json: unknown = null;
    if (text.length > 0) { try { json = JSON.parse(text); } catch { json = null; } }
    return { ok: response.ok, status: response.status, text, json };
  }, { url, method: options.method ?? "GET", data: options.data }) as Promise<SessionJsonResponse<T>>;
}

async function createCompanyForSession(page: Page, name: string) {
  const created = await sessionJsonRequest<{ id: string; issuePrefix?: string | null }>(page, `${BASE}/api/companies`, { method: "POST", data: { name } });
  expect(created.ok).toBe(true);
  return created.json!;
}

async function newPage(browser: Browser) {
  const context = await browser.newContext();
  return { context, page: await context.newPage() };
}

test("a comment deleted by its author leaves another person's open task without a reload", async ({ browser, page }) => {
  test.setTimeout(180_000);
  page.setDefaultTimeout(15_000);
  await signUp(page, { ...ownerUser, email: `deleted-${ownerUser.email}` });
  const bootstrapToken = new URL(createBootstrapInvite()).pathname.split("/").at(-1);
  expect((await sessionJsonRequest(page, `${BASE}/api/invites/${bootstrapToken}/accept`, {
    method: "POST", data: { requestType: "human" },
  })).ok).toBe(true);
  const company = await createCompanyForSession(page, `Deleted comment ${runId}`);
  const prefix = company.issuePrefix ?? company.id;
  const invite = await sessionJsonRequest<{ inviteUrl: string }>(page, `${BASE}/api/companies/${company.id}/invites`, {
    method: "POST", data: { allowedJoinTypes: "human", humanRole: "operator" },
  });
  expect(invite.ok).toBe(true);
  const viewer = await newPage(browser);
  // Observe the viewer's real socket handshake; nothing is mocked.
  await viewer.page.addInitScript(() => {
    const NativeWebSocket = window.WebSocket;
    const sockets: WebSocket[] = [];
    (window as unknown as { deletedTestSockets: WebSocket[] }).deletedTestSockets = sockets;
    window.WebSocket = class extends NativeWebSocket {
      constructor(url: string | URL, protocols?: string | string[]) {
        super(url, protocols);
        sockets.push(this);
      }
    };
  });
  try {
    await signUp(viewer.page, { ...invitedUser, email: `deleted-${invitedUser.email}` });
    const token = new URL(invite.json!.inviteUrl, BASE).pathname.split("/").at(-1);
    expect((await sessionJsonRequest(viewer.page, `${BASE}/api/invites/${token}/accept`, {
      method: "POST", data: { requestType: "human" },
    })).ok).toBe(true);
    const task = await sessionJsonRequest<{ id: string; identifier: string }>(page, `${BASE}/api/companies/${company.id}/issues`, {
      method: "POST", data: { title: "Shared task with a withdrawn message", status: "backlog" },
    });
    expect(task.ok).toBe(true);
    const id = task.json!.id;
    const withdrawn = await sessionJsonRequest<{ id: string }>(page, `${BASE}/api/issues/${id}/comments`, {
      method: "POST", data: { body: "Message the author takes back." },
    });
    expect(withdrawn.ok).toBe(true);
    await viewer.page.goto(`${BASE}/${prefix}/issues/${task.json!.identifier}`);
    await expect(viewer.page.getByText("Message the author takes back.", { exact: true }).first()).toBeVisible();
    await viewer.page.waitForFunction((companyId) =>
      (window as unknown as { deletedTestSockets: WebSocket[] }).deletedTestSockets.some(socket =>
        socket.url.includes(`/companies/${companyId}/events/ws`) && socket.readyState === WebSocket.OPEN), company.id);
    // Control: a new comment by the author reaches the open page live.
    expect((await sessionJsonRequest(page, `${BASE}/api/issues/${id}/comments`, {
      method: "POST", data: { body: "Live comment that stays." },
    })).ok).toBe(true);
    await expect(viewer.page.getByText("Live comment that stays.", { exact: true }).first()).toBeVisible();
    const frames: Array<{ payload?: { entityId?: string; action?: string } }> = [];
    viewer.page.on("websocket", socket => socket.on("framereceived", frame => {
      try { frames.push(JSON.parse(String(frame.payload))); } catch { /* ignore control frames */ }
    }));
    await viewer.page.reload();
    await viewer.page.waitForFunction((companyId) =>
      (window as unknown as { deletedTestSockets: WebSocket[] }).deletedTestSockets.some(socket =>
        socket.url.includes(`/companies/${companyId}/events/ws`) && socket.readyState === WebSocket.OPEN), company.id);
    await expect(viewer.page.getByText("Message the author takes back.", { exact: true }).first()).toBeVisible();
    // The author withdraws the first message (the request a Stop makes when it returns a message to the draft).
    const deleted = await sessionJsonRequest(page, `${BASE}/api/issues/${id}/comments/${withdrawn.json!.id}`, { method: "DELETE" });
    expect(deleted.ok).toBe(true);
    // The deletion reaches the viewer's open page as a live event.
    await expect.poll(() => frames.some(e => e.payload?.entityId === id && e.payload?.action === "issue.comment_deleted")).toBe(true);
    await expect(viewer.page.getByText("Message the author takes back.", { exact: true })).toHaveCount(0, { timeout: 5_000 });
    await expect(viewer.page.getByText("Live comment that stays.", { exact: true }).first()).toBeVisible();
  } finally { await viewer.context.close(); }
});
