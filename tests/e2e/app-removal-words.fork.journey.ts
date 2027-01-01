import { createServer } from "node:http";
import { expect, test, type APIResponse, type Page } from "@playwright/test";
import { listenOnFetchAllowedPort } from "./fetch-allowed-port";

// A person removes an app and reads beside the button what happens to its key.
// Paperclip cannot end a pasted key at the app itself, so the page says that it
// can still work there. An app that was connected without a key or a sign-in
// has nothing to end, and nothing to enter again.
const APPS = {
  "Cedar Desk": { key: null, left: null, again: "You can connect it again later." },
  "Fern Board": {
    key: "synthetic-key-of-fern-board",
    left: "A key or sign-in from Fern Board can still work there until you change or end it at Fern Board.",
    again: "To connect it again later, sign in or enter a key again.",
  },
} as const;
const NEVER_ENTERED = /key|sign[- ]?in/i;

async function json(response: APIResponse) {
  expect(response.ok(), `${response.url()} ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function startApp() {
  const server = createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => (raw += chunk));
    req.on("end", () => {
      const message = raw ? JSON.parse(raw) : {};
      const result = message.method === "initialize"
        ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "synthetic", version: "1" } }
        : message.method === "tools/list"
          ? { tools: [{ name: "read_row", description: "Reads a row", inputSchema: { type: "object", properties: {} } }] }
          : {};
      res.statusCode = message.id === undefined ? 202 : 200;
      res.setHeader("content-type", "application/json");
      res.end(message.id === undefined ? "" : JSON.stringify({ jsonrpc: "2.0", id: message.id, result }));
    });
  });
  const port = await listenOnFetchAllowedPort(server);
  return { url: `http://127.0.0.1:${port}/mcp`, close: () => new Promise<void>((resolve) => server.close(() => resolve())) };
}

async function openRemoval(page: Page, prefix: string, applicationId: string) {
  await page.goto(`/${prefix}/apps/plugin/${encodeURIComponent(`application:${applicationId}`)}`);
  await page.locator('button[aria-label^="Manage "][aria-label$=" connection"]').first().click();
  await page.getByRole("menuitem", { name: "Remove connection" }).click();
  return page.getByRole("alertdialog");
}

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`on a ${device}, removing an app says what is left of its key, and nothing about a key that was never entered`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const app = await startApp();
    try {
      const company = await json(await request.post("/api/companies", { data: { name: `Removal words ${device} ${Date.now()}` } }));
      const agent = await json(await request.post(`/api/companies/${company.id}/agents`, {
        data: { name: "Scout", role: "qa", adapterType: "process", adapterConfig: { command: "node", args: ["-e", "0"] } },
      }));
      for (const [name, { key, left, again }] of Object.entries(APPS)) {
        const connected = await json(await request.post(`/api/companies/${company.id}/tools/apps/connect`, {
          data: { link: `${app.url}?app=${encodeURIComponent(name)}`, name, ...(key ? { credentialValues: { "credentials.authorization": key } } : {}) },
        }));
        await json(await request.post(`/api/companies/${company.id}/tools/apps/${connected.connectionId}/finish`, {
          data: { enabledCatalogEntryIds: connected.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: [agent.id] } },
        }));
        const { applicationId } = await json(await request.get(`/api/tool-connections/${connected.connectionId}`));

        await page.goto(`/${company.issuePrefix}/apps/${connected.connectionId}/advanced`);
        await page.getByRole("button", { name: "Danger zone" }).click();
        const line = page.getByText(/^Agents lose access immediately\./);
        await expect(line).toHaveText(["Agents lose access immediately.", left, again].filter(Boolean).join(" "));

        const dialog = await openRemoval(page, company.issuePrefix, applicationId);
        await expect(dialog).toContainText(again);
        if (left) await expect(dialog).toContainText(left);
        else await expect(dialog).not.toContainText(NEVER_ENTERED);

        await dialog.getByRole("button", { name: "Remove connection" }).click();
        const message = page.getByText(new RegExp(`^${name} is no longer available to agents through this connection\\.`));
        await expect(message).toHaveText([`${name} is no longer available to agents through this connection.`, left].filter(Boolean).join(" "));
        const { status } = await json(await request.get(`/api/tool-connections/${connected.connectionId}`));
        expect(status).toBe("archived");
      }
    } finally {
      await app.close();
    }
  });

  test(`on a ${device}, Disconnect asks for no key that was never entered, and a Google sign-in, which ends with the app, has no such sentence`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const app = await startApp();
    try {
      const company = await json(await request.post("/api/companies", { data: { name: `Disconnect words ${device} ${Date.now()}` } }));
      for (const [auth, words] of [
        ["none", "Agents lose access immediately. Other connections are unaffected. Actions already sent to the provider may still complete. You can connect it again later."],
        ["bearer", "Agents lose access immediately. A key or sign-in from Executor can still work there until you change or end it at Executor. Other connections are unaffected. Actions already sent to the provider may still complete. To connect it again later, sign in or enter a key again."],
      ] as const) {
        const connected = await json(await request.post(`/api/companies/${company.id}/tools/apps/connect`, {
          data: { galleryKey: "executor", connectionMethodKey: "mcp", name: `Executor ${auth}`, link: `${app.url}?app=executor-${auth}`, authMode: auth, ...(auth === "bearer" ? { credentialValues: { "credentials.authorization": "synthetic-key-of-executor" } } : {}) },
        }));
        await json(await request.post(`/api/companies/${company.id}/tools/apps/${connected.connectionId}/finish`, {
          data: { enabledCatalogEntryIds: connected.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" },
        }));
        await page.goto(`/${company.issuePrefix}/apps/${connected.connectionId}/permissions`);
        await page.getByRole("button", { name: "Disconnect", exact: true }).click();
        await expect(page.getByRole("alertdialog").getByText(/^Agents lose access/)).toHaveText(words);
      }

      // Executor itself behind a Google sign-in: Paperclip ends that one, and a new one is still needed to connect again.
      const signedIn = await json(await request.post(`/api/companies/${company.id}/tools/connections`, {
        data: { name: "Executor with Google", transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true,
          config: { url: `${app.url}?app=executor-google`, sourceTemplateKey: "executor", connectionMethodKey: "mcp", oauth: { provider: "custom", tokenUrl: "https://oauth2.googleapis.com/token" } } },
      }));
      await page.goto(`/${company.issuePrefix}/apps/${signedIn.id}/permissions`);
      await page.getByRole("button", { name: "Disconnect", exact: true }).click();
      const disconnect = page.getByRole("alertdialog");
      await expect(disconnect.getByText(/^Agents lose access/)).toHaveText("Agents lose access immediately. Other connections are unaffected. Actions already sent to the provider may still complete. To connect it again later, sign in or enter a key again.");
      await disconnect.getByRole("button", { name: "Disconnect connection" }).click();
      await expect(page.getByText(/^The connection was removed and agents can no longer use it\./)).toHaveText("The connection was removed and agents can no longer use it.");
      expect((await json(await request.get(`/api/tool-connections/${signedIn.id}`))).status).toBe("archived");

      // Saved as somebody's own sign-in client for Google, without a template that says so.
      const google = await json(await request.post(`/api/companies/${company.id}/tools/connections`, {
        data: { name: "Team Drive", transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true,
          config: { url: `${app.url}?app=drive`, oauth: { provider: "custom", tokenUrl: "https://oauth2.googleapis.com/token" } } },
      }));
      await page.goto(`/${company.issuePrefix}/apps/${google.id}/advanced`);
      await page.getByRole("button", { name: "Danger zone" }).click();
      await expect(page.getByText(/^Agents lose access immediately\./)).toHaveText("Agents lose access immediately. To connect it again later, sign in or enter a key again.");
    } finally {
      await app.close();
    }
  });

  test(`on a ${device}, an old connection that can only be removed asks nobody to connect it again, and speaks of a key only if it has one`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const app = await startApp();
    try {
      const company = await json(await request.post("/api/companies", { data: { name: `Retired words ${device} ${Date.now()}` } }));
      const secret = await json(await request.post(`/api/companies/${company.id}/secrets`, {
        data: { name: "Old key", key: `old_key_${device}_${Date.now()}`, provider: "local_encrypted", value: "synthetic-old-key" },
      }));
      for (const [name, keyed] of [["Old calendar", false], ["Old mailbox", true]] as const) {
        // Composio's first connector. Paperclip no longer makes such records, so the page gets one that was saved before.
        const old = await json(await request.post(`/api/companies/${company.id}/tools/connections`, {
          data: { name, transport: "mcp_remote", authKind: keyed ? "api_key" : "none", status: "active", enabled: true,
            config: { url: `${app.url}?app=composio-${keyed}`, provider: "composio" },
            ...(keyed ? {
              credentialRefs: [{ name: "credentials.authorization", secretId: secret.id, placement: "header", key: "Authorization", prefix: "Bearer " }],
              credentialSecretRefs: [{ secretId: secret.id, configPath: "credentials.authorization", versionSelector: "latest" }],
            } : {}) },
        }));
        const left = keyed ? ` A key or sign-in from ${name} can still work there until you change or end it at ${name}.` : "";

        const dialog = await openRemoval(page, company.issuePrefix, old.applicationId);
        await expect(dialog.getByText(/^Agents lose access immediately\./)).toHaveText(`Agents lose access immediately.${left}`);

        await page.goto(`/${company.issuePrefix}/apps/${old.id}`);
        await expect(page.getByText("Connection retired")).toBeVisible();
        await page.getByRole("button", { name: "Danger zone" }).click();
        await expect(page.getByText(/^Agents lose access immediately\./)).toHaveText(`Agents lose access immediately.${left}`);
        // Nothing but the removal: no pause, no other key, no new sign-in.
        await expect(page.getByRole("switch", { name: "Pause connection" })).toHaveCount(0);
        await expect(page.getByRole("button", { name: /^(Replace|Reconnect)/ })).toHaveCount(0);
        await page.getByRole("button", { name: "Remove app" }).click();
        await page.getByRole("button", { name: "Yes, remove it" }).click();
        await expect(page.getByText(/^The connection was removed and agents can no longer use it\./)).toHaveText(`The connection was removed and agents can no longer use it.${left}`);
        expect((await json(await request.get(`/api/tool-connections/${old.id}`))).status).toBe("archived");
      }
    } finally {
      await app.close();
    }
  });
}
