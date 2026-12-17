import { readFile } from "node:fs/promises";
import { expect, test, type Locator, type Page } from "@playwright/test";
import { closeRegisteredClients, companySecretProviderConfigs, createDb } from "../../packages/db/src/index.ts";

/**
 * Linking a 1Password field by hand from the Secrets page, on an install whose default store is Paperclip's own and
 * which has a 1Password vault. 1Password links fields that already exist and never stores a value, so choosing its
 * vault, or the link offered beside the value field, opens the link form instead of falling back to the default store.
 *
 * The vault is set up straight in the database: the server these specs share has no 1Password settings, so its API
 * refuses to add one. For the same reason the server refuses the link itself with its fixed "not ready" error: the link
 * reached the server with 1Password's vault and a reference made of ids.
 */

const VAULT_NAME = "Team 1Password";
const VAULT_OPTION = `${VAULT_NAME} · 1Password`;
const REFERENCE = `op://${"v".repeat(26)}/${"i".repeat(26)}/credential`;
const NOT_READY = "The 1Password provider is not ready on this server.";

async function companyWithOnePasswordVault(page: Page, name: string) {
  const res = await page.request.post("/api/companies", { data: { name } });
  expect(res.ok(), `create company failed ${res.status()}: ${await res.text()}`).toBe(true);
  const company = await res.json();
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const connectionString = config.database.connectionString as string;
  const db = createDb(connectionString);
  try {
    const [vault] = await db.insert(companySecretProviderConfigs).values({
      companyId: company.id, provider: "onepassword", displayName: VAULT_NAME, status: "ready", config: { vaultId: "v".repeat(26) },
    }).returning();
    return { id: company.id as string, prefix: company.issuePrefix as string, vaultId: vault!.id };
  } finally {
    await closeRegisteredClients(connectionString, { scope: "database" });
  }
}

async function openNewSecret(page: Page, prefix: string) {
  await page.goto(`/${prefix}/company/settings/secrets`);
  await page.getByRole("button", { name: "New secret" }).first().click();
  const dialog = page.getByRole("dialog", { name: "New secret" });
  await expect(dialog).toBeVisible();
  await dialog.getByLabel("Name", { exact: true }).fill("Linked deploy key");
  return dialog;
}

async function linkAndExpectServerRefusal(page: Page, dialog: Locator, company: { id: string; vaultId: string }) {
  const field = dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`);
  await expect(field).toBeVisible();
  await expect(dialog.getByLabel("Value", { exact: true })).toHaveCount(0);
  await field.fill(REFERENCE);
  const response = page.waitForResponse((candidate) =>
    candidate.request().method() === "POST" && new URL(candidate.url()).pathname === `/api/companies/${company.id}/secrets`);
  await dialog.getByRole("button", { name: "Link secret" }).click();
  const reply = await response;
  expect(reply.request().postDataJSON()).toMatchObject({
    provider: "onepassword", providerConfigId: company.vaultId, managedMode: "external_reference", externalRef: REFERENCE,
  });
  // The server's own refusal, made before any call to 1Password.
  expect(reply.status()).toBe(503);
  expect(await reply.json()).toMatchObject({ error: NOT_READY, details: { code: "provider_unavailable", provider: "onepassword" } });
  await expect(dialog.getByTestId("secret-create-error")).toBeVisible();
  await expect(field).toHaveValue(REFERENCE);
}

test("choosing the 1Password vault opens the link form, not the default store", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password manual link by vault");
  const dialog = await openNewSecret(page, company.prefix);
  const storedIn = dialog.getByLabel("Stored in", { exact: true });
  await storedIn.selectOption(`onepassword:${company.vaultId}`);
  await linkAndExpectServerRefusal(page, dialog, company);
  // The vault stays chosen, and the list does not call it unavailable.
  await expect(storedIn).toHaveValue(`onepassword:${company.vaultId}`);
  await expect(storedIn.locator("option:checked")).toHaveText(VAULT_OPTION);
});

test("the value form offers linking a 1Password field on its own", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password manual link from the value form");
  const dialog = await openNewSecret(page, company.prefix);
  await expect(dialog.getByLabel("Value", { exact: true })).toBeVisible();
  await dialog.getByRole("button", { name: `Link a field that already exists in ${VAULT_OPTION} instead` }).click();
  await linkAndExpectServerRefusal(page, dialog, company);
});
