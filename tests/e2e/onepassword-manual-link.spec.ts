import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { expect, test, type Locator, type Page } from "@playwright/test";
import {
  closeRegisteredClients, companySecretProviderConfigs, companySecrets, companySecretVersions, createDb,
} from "../../packages/db/src/index.ts";

/**
 * Linking a 1Password field by hand from the Secrets page, on an install whose default store is Paperclip's own and
 * which has a 1Password vault. 1Password links fields that already exist and never stores a value, so choosing its
 * vault, or the link offered beside the value field, opens the link form instead of falling back to the default store.
 *
 * A link always names one of the company's 1Password vaults, so with none that is ready nothing offers one; a vault is
 * a link target only while its status is `ready`, the one status the server's guard accepts for a link. A linked
 * pointer has nothing to re-point or replace, so neither its row menu nor its details offer it. A link's name and key
 * are built by the server from the field's ids, so the form asks for neither, offers no folder, and sends no key.
 *
 * The server these specs share has 1Password set up, but maps no company they create to a vault. So the vault is set
 * up straight in the database, as the server's API refuses to add one, and the server refuses the link itself with its
 * fixed "not mapped" error, before any call to 1Password: the link reached the server with 1Password's vault and a
 * reference made of ids.
 */

const VAULT_NAME = "Team 1Password";
const VAULT_OPTION = `${VAULT_NAME} · 1Password`;
const REFERENCE = `op://${"v".repeat(26)}/${"i".repeat(26)}/credential`;
const NOT_MAPPED = "This company is not mapped to that 1Password vault on this server.";

async function withDatabase<T>(run: (db: ReturnType<typeof createDb>) => Promise<T>): Promise<T> {
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const connectionString = config.database.connectionString as string;
  try {
    return await run(createDb(connectionString));
  } finally {
    await closeRegisteredClients(connectionString, { scope: "database" });
  }
}

async function companyWithOnePasswordVault(page: Page, name: string) {
  const res = await page.request.post("/api/companies", { data: { name } });
  expect(res.ok(), `create company failed ${res.status()}: ${await res.text()}`).toBe(true);
  const company = await res.json();
  return await withDatabase(async (db) => {
    const [vault] = await db.insert(companySecretProviderConfigs).values({
      companyId: company.id, provider: "onepassword", displayName: VAULT_NAME, status: "ready", config: { vaultId: "v".repeat(26) },
    }).returning();
    return { id: company.id as string, prefix: company.issuePrefix as string, vaultId: vault!.id };
  });
}

/** A pointer the company linked earlier, as a link writes it: named and keyed from the field's ids. */
async function linkedPointer(company: { id: string; vaultId: string }) {
  const itemId = "p".repeat(26);
  const reference = `op://${"v".repeat(26)}/${itemId}/credential`;
  const digest = createHash("sha256").update(reference, "utf8").digest("hex");
  const fingerprint = createHash("sha256").update(`onepassword:${reference}`, "utf8").digest("hex");
  return await withDatabase(async (db) => {
    const [secret] = await db.insert(companySecrets).values({
      companyId: company.id, scope: "company", provider: "onepassword", providerConfigId: company.vaultId, status: "active",
      managedMode: "external_reference", externalRef: reference, name: reference, key: `op.${itemId}.credential.${digest.slice(0, 12)}`,
      latestVersion: 1,
    }).returning();
    await db.insert(companySecretVersions).values({
      secretId: secret!.id, version: 1, status: "current", providerVersionRef: null, valueSha256: fingerprint, fingerprintSha256: fingerprint,
      material: { scheme: "onepassword_reference_v1", provider: "onepassword", reference },
    });
    return { id: secret!.id, name: reference, folder: `op:/${"v".repeat(26)}/${itemId}` };
  });
}

/** Sets a provider vault's status through the vault API, as a board member does, and reads it back from the server. */
async function setVaultStatus(page: Page, vaultId: string, status: "ready" | "warning" | "disabled") {
  const patched = await page.request.fetch(`/api/secret-provider-configs/${vaultId}`, { method: "PATCH", data: { status } });
  expect(patched.ok(), `vault update failed ${patched.status()}: ${await patched.text()}`).toBe(true);
  const read = await page.request.get(`/api/secret-provider-configs/${vaultId}`);
  expect(read.ok(), `vault read failed ${read.status()}: ${await read.text()}`).toBe(true);
  expect(await read.json()).toMatchObject({ id: vaultId, status });
}

/** Removes a provider vault through the vault API, and reads back that it is gone. */
async function removeVault(page: Page, vaultId: string) {
  const removed = await page.request.delete(`/api/secret-provider-configs/${vaultId}`);
  expect(removed.ok(), `vault removal failed ${removed.status()}: ${await removed.text()}`).toBe(true);
  expect((await page.request.get(`/api/secret-provider-configs/${vaultId}`)).status()).toBe(404);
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
  // The form says when a change in 1Password arrives, also on a server that keeps values for a time.
  await expect(field).toHaveAccessibleDescription(/A change there arrives with the next use, or within an hour if this server keeps values/);
  await field.fill(REFERENCE);
  const response = page.waitForResponse((candidate) =>
    candidate.request().method() === "POST" && new URL(candidate.url()).pathname === `/api/companies/${company.id}/secrets`);
  await dialog.getByRole("button", { name: "Link secret" }).click();
  const reply = await response;
  expect(reply.request().postDataJSON()).toMatchObject({
    provider: "onepassword", providerConfigId: company.vaultId, managedMode: "external_reference", externalRef: REFERENCE,
  });
  // The server's own refusal, made before any call to 1Password.
  expect(reply.status()).toBe(403);
  expect(await reply.json()).toMatchObject({ error: NOT_MAPPED, details: { code: "access_denied", provider: "onepassword" } });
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

test("with no 1Password vault, nothing offers a 1Password link, which could only be refused", async ({ page }) => {
  const res = await page.request.post("/api/companies", { data: { name: "1Password without a vault" } });
  expect(res.ok(), `create company failed ${res.status()}: ${await res.text()}`).toBe(true);
  const company = await res.json();
  await page.goto(`/${company.issuePrefix}/company/settings/secrets`);
  await page.getByRole("button", { name: "New secret" }).first().click();
  const dialog = page.getByRole("dialog", { name: "New secret" });
  await expect(dialog.getByLabel("Value", { exact: true })).toBeVisible();
  // 1Password is set up on the server, but a link names one of the company's vaults and this company has none.
  await expect(dialog.getByRole("button", { name: /^Link a field that already exists in .* instead$/ })).toHaveCount(0);
  await expect(dialog.locator('option[value^="onepassword:"]')).toHaveCount(0);
});

test("a 1Password vault is a link target only while it is ready: not in warning, and not disabled", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault status");
  const anyLinkShortcut = (dialog: Locator) =>
    dialog.getByRole("button", { name: /^Link a field that already exists in .* instead$/ });

  // Ready: the value form offers the link, so the checks below look for something that is there when it is offered.
  await setVaultStatus(page, company.vaultId, "ready");
  let dialog = await openNewSecret(page, company.prefix);
  await expect(dialog.getByRole("button", { name: `Link a field that already exists in ${VAULT_OPTION} instead` })).toBeVisible();

  // Warning: the server refuses a link to this vault before any call, so nothing offers one; chosen from the vault
  // list, which marks it unavailable, the form says why.
  await setVaultStatus(page, company.vaultId, "warning");
  dialog = await openNewSecret(page, company.prefix);
  await expect(dialog.getByLabel("Value", { exact: true })).toBeVisible();
  await expect(anyLinkShortcut(dialog)).toHaveCount(0);
  const storedIn = dialog.getByLabel("Stored in", { exact: true });
  await expect(storedIn.locator(`option[value="onepassword:${company.vaultId}"]`)).toHaveText(`${VAULT_OPTION} — unavailable`);
  await storedIn.selectOption(`onepassword:${company.vaultId}`);
  await expect(dialog.getByRole("alert").filter({ hasText: "status is warning, and a 1Password link needs one that is ready" }))
    .toBeVisible();

  // Disabled: the vault is not offered at all.
  await setVaultStatus(page, company.vaultId, "disabled");
  dialog = await openNewSecret(page, company.prefix);
  await expect(dialog.getByLabel("Value", { exact: true })).toBeVisible();
  await expect(anyLinkShortcut(dialog)).toHaveCount(0);
  await expect(dialog.locator('option[value^="onepassword:"]')).toHaveCount(0);
});

/** A ready AWS vault, added through the vault API and read back: a vault that also takes links. */
async function readyAwsVault(page: Page, companyId: string) {
  const created = await page.request.post(`/api/companies/${companyId}/secret-provider-configs`, {
    data: { provider: "aws_secrets_manager", displayName: "Team AWS", status: "ready", config: { region: "us-east-1" } },
  });
  expect(created.ok(), `AWS vault create failed ${created.status()}: ${await created.text()}`).toBe(true);
  const id = (await created.json()).id as string;
  const read = await page.request.get(`/api/secret-provider-configs/${id}`);
  expect(await read.json()).toMatchObject({ id, provider: "aws_secrets_manager", status: "ready" });
  return id;
}

/** Counts the requests that would create a secret for the company. */
function watchCreations(page: Page, companyId: string) {
  const creations: string[] = [];
  page.on("request", (request) => {
    if (request.method() === "POST" && new URL(request.url()).pathname === `/api/companies/${companyId}/secrets`) {
      creations.push(request.url());
    }
  });
  return creations;
}

/**
 * Link secret is clicked on a choice that cannot take the link: the choice and its reason stay, no request is sent, and
 * the company's catalog, read back through the API, is empty.
 */
async function expectBlockedChoice(page: Page, dialog: Locator, input: {
  companyId: string; value: string; reason: string; creations: string[];
}) {
  const storedIn = dialog.getByLabel("Stored in", { exact: true });
  const reason = dialog.getByRole("alert").filter({ hasText: input.reason });
  await expect(storedIn).toHaveValue(input.value);
  await expect(reason).toBeVisible();
  await dialog.getByRole("button", { name: "Link secret" }).click();
  await expect(storedIn).toHaveValue(input.value);
  await expect(reason).toBeVisible();
  const catalog = await page.request.get(`/api/companies/${input.companyId}/secrets/catalog`);
  expect(catalog.ok(), `catalog read failed ${catalog.status()}`).toBe(true);
  expect(await catalog.json()).toEqual([]);
  expect(input.creations).toEqual([]);
}

/**
 * The person's network drops and comes back: the page then reads its lists again, the vault list among them. Each
 * change to a vault below is made through the vault API first, so this read is the one that brings it to the form.
 */
async function dropNetworkAndReturn(page: Page, companyId: string) {
  const reread = page.waitForResponse((response) =>
    response.request().method() === "GET" &&
    new URL(response.url()).pathname === `/api/companies/${companyId}/secret-provider-configs`);
  await page.context().setOffline(true);
  await page.context().setOffline(false);
  await reread;
}

test("the vault list offers import from an AWS vault and from a 1Password vault", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password and AWS vaults that import");
  await readyAwsVault(page, company.id);
  await page.goto(`/${company.prefix}/company/settings/secrets`);
  await page.getByRole("tab", { name: "Vaults" }).click();
  for (const vault of ["Team AWS", VAULT_NAME]) {
    await page.getByRole("button", { name: `Actions for ${vault}`, exact: true }).click();
    await expect(page.getByRole("menuitem", { name: "Import secrets from it" })).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByRole("menu")).toHaveCount(0);
  }
});

const NOT_READY_REASON = "status is warning, and a 1Password link needs one that is ready";
const GONE_REASON = "The vault you chose is no longer available.";

test("beside an AWS vault, ready or not, a chosen 1Password vault that is ready is linked as 1Password", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault ready beside AWS");
  const awsVaultId = await readyAwsVault(page, company.id);
  let dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(`onepassword:${company.vaultId}`);
  await linkAndExpectServerRefusal(page, dialog, company);
  // The AWS vault in warning changes nothing for the 1Password choice.
  await setVaultStatus(page, awsVaultId, "warning");
  dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(`onepassword:${company.vaultId}`);
  await linkAndExpectServerRefusal(page, dialog, company);
});

test("a chosen 1Password vault that is not ready stays chosen beside an AWS vault, ready or not: it says why and creates nothing", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault in warning beside AWS");
  await setVaultStatus(page, company.vaultId, "warning");
  const awsVaultId = await readyAwsVault(page, company.id);
  const creations = watchCreations(page, company.id);
  let dialog = await openNewSecret(page, company.prefix);
  const value = `onepassword:${company.vaultId}`;
  await expect(dialog.getByLabel("Stored in", { exact: true }).locator(`option[value="aws_secrets_manager:${awsVaultId}"]`)).toHaveCount(1);
  // The person chooses the 1Password vault: it stays chosen, and the form says why it cannot take the link.
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await expect(dialog.getByLabel("Stored in", { exact: true })).toHaveValue(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: NOT_READY_REASON, creations });
  // The same with the AWS vault in warning: nothing else can take the link either.
  await setVaultStatus(page, awsVaultId, "warning");
  dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: NOT_READY_REASON, creations });
});

test("a chosen 1Password vault that fails its health check stays chosen beside a ready AWS vault", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault failing its health check");
  // The server's own health check: this company is mapped to no 1Password vault here, so the check fails.
  const checked = await page.request.post(`/api/secret-provider-configs/${company.vaultId}/health`);
  expect(checked.ok(), `health check failed ${checked.status()}: ${await checked.text()}`).toBe(true);
  expect(await checked.json()).toMatchObject({ status: "error", message: NOT_MAPPED });
  const read = await page.request.get(`/api/secret-provider-configs/${company.vaultId}`);
  expect(await read.json()).toMatchObject({ status: "ready", healthStatus: "error" });
  await readyAwsVault(page, company.id);
  const creations = watchCreations(page, company.id);
  const dialog = await openNewSecret(page, company.prefix);
  await expect(dialog.getByRole("button", { name: /^Link a field that already exists in .* instead$/ })).toHaveCount(0);
  const value = `onepassword:${company.vaultId}`;
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: NOT_MAPPED, creations });
});

test("a chosen 1Password vault that stops being ready while the form is open stays chosen beside a ready AWS vault", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault changed while chosen");
  await readyAwsVault(page, company.id);
  const creations = watchCreations(page, company.id);
  const value = `onepassword:${company.vaultId}`;
  // Chosen in the vault list, then the vault turns warning and the page reads the vault list again.
  let dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await setVaultStatus(page, company.vaultId, "warning");
  await dropNetworkAndReturn(page, company.id);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: NOT_READY_REASON, creations });
  // Chosen by the value form's shortcut, then the vault is disabled and the page reads the vault list again.
  await setVaultStatus(page, company.vaultId, "ready");
  dialog = await openNewSecret(page, company.prefix);
  await dialog.getByRole("button", { name: `Link a field that already exists in ${VAULT_OPTION} instead` }).click();
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await setVaultStatus(page, company.vaultId, "disabled");
  await dropNetworkAndReturn(page, company.id);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: "This vault is disabled.", creations });
});

test("with no other vault ready for the link, a chosen 1Password vault that stops being ready or is removed while the form is open stays chosen", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password vault changed with no other link target");
  // An AWS vault in warning.
  const awsVaultId = await readyAwsVault(page, company.id);
  await setVaultStatus(page, awsVaultId, "warning");
  const creations = watchCreations(page, company.id);
  const value = `onepassword:${company.vaultId}`;
  let dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await setVaultStatus(page, company.vaultId, "warning");
  await dropNetworkAndReturn(page, company.id);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: NOT_READY_REASON, creations });
  // With no AWS vault at all, the chosen vault is removed: the form keeps it and says it is gone.
  await removeVault(page, awsVaultId);
  await setVaultStatus(page, company.vaultId, "ready");
  dialog = await openNewSecret(page, company.prefix);
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await removeVault(page, company.vaultId);
  await dropNetworkAndReturn(page, company.id);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: GONE_REASON, creations });
});

test("a chosen 1Password vault removed while the form is open is not replaced by the company's other 1Password vault", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "Two 1Password vaults, one removed");
  const other = await withDatabase(async (db) => {
    const [vault] = await db.insert(companySecretProviderConfigs).values({
      companyId: company.id, provider: "onepassword", displayName: "Second 1Password", status: "ready", config: { vaultId: "v".repeat(26) },
    }).returning();
    return vault!.id;
  });
  const creations = watchCreations(page, company.id);
  const value = `onepassword:${company.vaultId}`;
  const dialog = await openNewSecret(page, company.prefix);
  const storedIn = dialog.getByLabel("Stored in", { exact: true });
  await expect(storedIn.locator(`option[value="onepassword:${other}"]`)).toHaveCount(1);
  await storedIn.selectOption(value);
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  await removeVault(page, company.vaultId);
  await dropNetworkAndReturn(page, company.id);
  await expectBlockedChoice(page, dialog, { companyId: company.id, value, reason: GONE_REASON, creations });
});

test("a 1Password pointer offers no reference change, in its row menu or its details", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password pointer actions");
  const pointer = await linkedPointer(company);
  await page.goto(`/${company.prefix}/company/settings/secrets?path=${encodeURIComponent(pointer.folder)}`);
  await page.getByRole("button", { name: `Actions for ${pointer.name}` }).click();
  await expect(page.getByRole("menuitem", { name: "Details and agent access" })).toBeVisible();
  await expect(page.getByRole("menuitem", { name: /Change reference|Replace value/ })).toHaveCount(0);
  await page.keyboard.press("Escape");

  await page.goto(`/${company.prefix}/company/settings/secrets?secret=${pointer.id}`);
  await expect(page.getByRole("button", { name: `More actions for ${pointer.name}` })).toBeVisible();
  await expect(page.getByRole("button", { name: /Change reference|Replace value/ })).toHaveCount(0);
});

test("a 1Password link asks for no key and sends none: Paperclip builds it from the field's ids", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password link without a key");
  const dialog = await openNewSecret(page, company.prefix);
  await dialog.getByRole("button", { name: "More options" }).click();
  // A key typed for a value stored in Paperclip ...
  await dialog.getByLabel("Key", { exact: true }).fill("a-key-the-server-would-discard");
  // ... is neither asked for nor sent once the 1Password vault is chosen.
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(`onepassword:${company.vaultId}`);
  await expect(dialog.getByLabel("Key", { exact: true })).toHaveCount(0);
  await expect(dialog.getByTestId("new-secret-key-from-ids")).toContainText("from its vault, item and field ids");
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  const response = page.waitForResponse((candidate) =>
    candidate.request().method() === "POST" && new URL(candidate.url()).pathname === `/api/companies/${company.id}/secrets`);
  await dialog.getByRole("button", { name: "Link secret" }).click();
  const sent = (await response).request().postDataJSON();
  expect(sent).toMatchObject({ provider: "onepassword", managedMode: "external_reference", externalRef: REFERENCE });
  expect(sent).not.toHaveProperty("key");
});

test("a 1Password link asks for no name and offers no folder: Paperclip names it from the field's ids", async ({ page }) => {
  const company = await companyWithOnePasswordVault(page, "1Password link without a name");
  await page.goto(`/${company.prefix}/company/settings/secrets?path=staging`);
  await page.getByRole("button", { name: "New secret" }).first().click();
  const dialog = page.getByRole("dialog", { name: "New secret" });
  // A value stored in Paperclip from inside a folder is named in that folder ...
  await expect(dialog.getByRole("button", { name: "Remove folder prefix" })).toBeVisible();
  await dialog.getByLabel("Name", { exact: true }).fill("a-name-the-server-would-discard");
  // ... but a 1Password link is named by the server from the field's ids: no name is asked and no folder offered.
  await dialog.getByLabel("Stored in", { exact: true }).selectOption(`onepassword:${company.vaultId}`);
  await expect(dialog.getByLabel("Name", { exact: true })).toHaveCount(0);
  await expect(dialog.getByRole("button", { name: "Remove folder prefix" })).toHaveCount(0);
  await expect(dialog.getByTestId("new-secret-name-from-ids")).toContainText("from its vault, item and field ids");
  await dialog.getByLabel(`Existing secret in ${VAULT_OPTION}`).fill(REFERENCE);
  const response = page.waitForResponse((candidate) =>
    candidate.request().method() === "POST" && new URL(candidate.url()).pathname === `/api/companies/${company.id}/secrets`);
  await dialog.getByRole("button", { name: "Link secret" }).click();
  // The API needs a name, so the link sends the field's ids; the server names the pointer from the ids it verifies.
  expect((await response).request().postDataJSON()).toMatchObject({
    provider: "onepassword", providerConfigId: company.vaultId, externalRef: REFERENCE, name: REFERENCE,
  });
});
