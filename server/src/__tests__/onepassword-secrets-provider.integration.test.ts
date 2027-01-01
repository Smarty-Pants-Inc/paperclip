/**
 * The `onepassword` secrets provider through the server's real HTTP routes and a real database, for everything that
 * needs no call to 1Password: readiness, the company-to-vault mapping, the refused items, `latest` only, link only and
 * company scope only, the hourly budget of board reads and the hourly ceiling on runtime reads. Nothing is replaced.
 * The provider's token here is a synthetic fixture string that no 1Password account accepts, so each refusal below is
 * the server's own, made before any call; where a case reaches the provider's worker (listing and agent reads, for the
 * budgets), the SDK refuses the fixture token before any network request. The calls themselves are proved by `onepassword-secrets-provider.live.integration.test.ts` against a
 * real account.
 */
import { createHash, randomUUID } from "node:crypto";
import { join } from "node:path";
import {
  companyMemberships, companySecretProviderConfigs, companySecrets, companySecretVersions, principalPermissionGrants, secretAccessEvents,
  toolApplications, toolConnections,
} from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const SETTINGS = {
  token: "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN",
  vaults: "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS",
  denied: "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS",
} as const;
const RUN_READS_PER_HOUR = "PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR";
const SAVED_ENV = [
  "PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", RUN_READS_PER_HOUR,
  ...Object.values(SETTINGS),
] as const;

const VAULT = "v".repeat(26);
const OTHER_VAULT = "w".repeat(26);
const ITEM = "i".repeat(26);
const OTHER_ITEM = "j".repeat(26);
const REFUSED_ITEM = "r".repeat(26);
// Not a 1Password token: a fixture string, so no call this file could make would succeed.
const FIXTURE_TOKEN = "integration-fixture-provider-token";
const ref = (itemId: string, fieldId = "credential", vaultId = VAULT) => `op://${vaultId}/${itemId}/${fieldId}`;
const sha256 = (text: string) => createHash("sha256").update(text, "utf8").digest("hex");
const AWS_ARN = "arn:aws:secretsmanager:us-east-1:123456789012:secret:fixture-deploy-key";
const ELSEWHERE = "This is a 1Password reference. Link it under a 1Password vault.";

const REFUSALS = {
  linkOnly: "The 1Password provider is link-only in stage 1: link an existing field by its ids, and change values in 1Password.",
  notReady: "The 1Password provider is not ready on this server.",
  notMapped: "This company is not mapped to that 1Password vault on this server.",
  refusedItem: "This 1Password item is never served.",
  pinnedVersion: "1Password secrets use only the latest value; a pinned version is refused.",
  invalidReference: "Use a reference made of ids: op://<vaultId>/<itemId>/<fieldId>, or op://<vaultId>/<itemId>/<sectionId>/<fieldId> for a field in a section.",
  companyScopeOnly: "1Password secrets are company secrets only.",
  relink: "A 1Password secret keeps the field it was linked to. Link another field as another secret.",
  nothingToRotate: "A 1Password secret has nothing to rotate in Paperclip: change the field's value in 1Password, and Paperclip reads it from there.",
  vaultNotReady: "A 1Password secret needs this company's 1Password provider vault, in the ready state.",
  tokenRefused: "1Password denied this read. Check the provider's service account and its vault access.",
  budget: "This company has used its hourly budget of 1Password reads for listing, linking and health checks. Try again later.",
  runBudget: "This company has reached its limit of 1Password reads for runs. Try again later.",
};

type Reply = { status: number; body: any };

describe("onepassword secrets provider through the real routes", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const saved = new Map<string, string | undefined>();

  function settings(next: { token?: string; vaults?: string; denied?: string }) {
    for (const [name, env] of Object.entries(SETTINGS) as Array<[keyof typeof SETTINGS, string]>) {
      const value = next[name];
      // The server moves its token out of the environment when it reads it, so an empty setting is how it loses one.
      if (value === undefined && name === "token") process.env[env] = "";
      else if (value === undefined) delete process.env[env];
      else process.env[env] = value;
    }
  }

  beforeAll(async () => {
    for (const name of SAVED_ENV) saved.set(name, process.env[name]);
    settings({});
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    // Each test signs in a new board member; the sign-in rate limit is for people, not this file.
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");
  }, 90_000);

  afterAll(async () => {
    try { await server?.close(); }
    finally {
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  /** A company with a board member, an agent in a running heartbeat run, and both callers. */
  async function company() {
    const fixture = await server.fixture({ connectionScenario: "fresh" });
    const companyId = fixture.companyId;
    const userId = fixture.responsibleUserId!;
    // The company's administrator, who may also configure its agents.
    await server.db.update(companyMemberships).set({ membershipRole: "admin" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    await server.db.insert(principalPermissionGrants).values({
      companyId, principalType: "user", principalId: userId, permissionKey: "agents:configure", grantedByUserId: userId,
    });
    const cookie = await server.humanSession(userId);
    const send = async (headers: Record<string, string>, method: string, path: string, body?: unknown): Promise<Reply> => {
      const response = await fetch(`${server.apiUrl}/api${path}`, {
        method,
        headers: { ...headers, ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      const text = await response.text();
      let parsed: unknown = text;
      try { parsed = JSON.parse(text); } catch { /* not JSON */ }
      return { status: response.status, body: parsed };
    };
    const board = (method: string, path: string, body?: unknown) => send({ cookie, origin: server.apiUrl }, method, path, body);
    const agentToken = createLocalAgentJwt(fixture.agentId, companyId, "paperclip_runner", fixture.runId);
    const agent = (method: string, path: string, body?: unknown) =>
      send({ Authorization: `Bearer ${agentToken}`, "X-Paperclip-Run-Id": fixture.runId }, method, path, body);
    const ready = (overrides: { denied?: string | undefined; vaults?: string } = {}) => settings({
      token: FIXTURE_TOKEN,
      vaults: overrides.vaults ?? `${companyId}:${VAULT}`,
      denied: "denied" in overrides ? overrides.denied : REFUSED_ITEM,
    });
    const createVault = (vaultId = VAULT) => board("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "onepassword", displayName: "Fixture 1Password vault", status: "ready", config: { vaultId },
    });
    // A ready AWS provider vault. Linking under it reads nothing from AWS.
    const createAwsVault = () => board("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "aws_secrets_manager", displayName: "Fixture AWS vault", status: "ready", config: { region: "us-east-1" },
    });
    const link = (providerConfigId: string, externalRef: string, extra: Record<string, unknown> = {}) =>
      board("POST", `/companies/${companyId}/secrets`, {
        name: "A name the caller chose", provider: "onepassword", providerConfigId, managedMode: "external_reference", externalRef, ...extra,
      });
    const listed = async () => {
      const reply = await board("GET", `/companies/${companyId}/secrets`);
      expect(reply.status).toBe(200);
      return (reply.body as Array<Record<string, unknown>>).filter((secret) => secret.provider === "onepassword");
    };
    /**
     * A pointer this company linked earlier, while its field was served: the rows a link writes after one verifying
     * read, by the ids 1Password returned. Its name and key are built from the ids, never from the item's title.
     */
    const linkedEarlier = async (providerConfigId: string, itemId = ITEM) => {
      const reference = ref(itemId);
      const fingerprint = sha256(`onepassword:${reference}`);
      const [secret] = await server.db.insert(companySecrets).values({
        companyId, scope: "company", provider: "onepassword", providerConfigId, status: "active", managedMode: "external_reference",
        externalRef: reference, name: reference, key: `op.${itemId}.credential.${sha256(reference).slice(0, 12)}`, latestVersion: 1,
      }).returning();
      await server.db.insert(companySecretVersions).values({
        secretId: secret!.id, version: 1, status: "current", providerVersionRef: null, valueSha256: fingerprint, fingerprintSha256: fingerprint,
        material: { scheme: "onepassword_reference_v1", provider: "onepassword", reference },
      });
      return secret!;
    };
    const bindToAgent = (secretId: string, version: number | "latest" = "latest") =>
      board("PATCH", `/agents/${fixture.agentId}`, {
        adapterConfig: { env: { FIXTURE_API_KEY: { type: "secret_ref", secretId, version } } },
      });
    const bindToProject = (secretId: string, version: number | "latest" = "latest") =>
      board("PATCH", `/projects/${fixture.projectId}`, { env: { FIXTURE_API_KEY: { type: "secret_ref", secretId, version } } });
    return { ...fixture, companyId, board, agent, ready, createVault, createAwsVault, link, listed, linkedEarlier, bindToAgent, bindToProject };
  }

  function expectRefusal(reply: Reply, status: number, code: string, message: string) {
    expect(reply.status, JSON.stringify(reply.body)).toBe(status);
    expect(reply.body).toMatchObject({ error: message, details: { code, provider: "onepassword" } });
  }

  it("is not ready and serves nothing without its settings, or without the refused-items list", async () => {
    const f = await company();
    settings({});
    const providers = await f.board("GET", `/companies/${f.companyId}/secret-providers`);
    expect(providers.status).toBe(200);
    expect((providers.body as any[]).find((provider) => provider.id === "onepassword")).toMatchObject({
      configured: false, requiresExternalRef: true, supportsManagedValues: false, supportsExternalValueWrites: false,
    });
    const health = await f.board("GET", `/companies/${f.companyId}/secret-providers/health`);
    expect((health.body.providers as any[]).find((provider) => provider.provider === "onepassword")).toMatchObject({
      status: "warn", details: { ready: false, tokenPresent: false, deniedItemsPresent: false },
    });
    // With no mapping, no 1Password provider vault can be made for this company.
    expectRefusal(await f.createVault(), 422, "access_denied", REFUSALS.notMapped);
    // The token and the refused-items list, but no company mapped to a vault: not ready either.
    settings({ token: FIXTURE_TOKEN, denied: REFUSED_ITEM });
    const unmapped = await f.board("GET", `/companies/${f.companyId}/secret-providers/health`);
    expect((unmapped.body.providers as any[]).find((provider) => provider.provider === "onepassword")).toMatchObject({
      status: "warn", details: { ready: false, tokenPresent: true, deniedItemsPresent: true, problems: ["allowed_vaults_missing"] },
    });

    // The token and the mapping, but no refused-items list: an absent list is not an empty list.
    f.ready({ denied: undefined });
    const vault = await f.createVault();
    expect(vault.status, JSON.stringify(vault.body)).toBe(201);
    expectRefusal(await f.link(vault.body.id, ref(ITEM)), 503, "provider_unavailable", REFUSALS.notReady);
    expect(await f.listed()).toEqual([]);

    // A pointer linked while the list was there is no longer bound or served.
    f.ready();
    const pointer = await f.linkedEarlier(vault.body.id);
    const bound = await f.bindToAgent(pointer.id);
    expect(bound.status, JSON.stringify(bound.body)).toBe(200);
    f.ready({ denied: undefined });
    expectRefusal(await f.bindToProject(pointer.id), 503, "provider_unavailable", REFUSALS.notReady);
    const read = await f.agent("POST", `/agents/me/secrets/${encodeURIComponent(pointer.key)}/value`);
    expectRefusal(read, 503, "provider_unavailable", REFUSALS.notReady);
    expect(JSON.stringify(read.body)).not.toContain(FIXTURE_TOKEN);
    const events = await f.board("GET", `/secrets/${pointer.id}/access-events`);
    expect(events.status).toBe(200);
    expect(events.body).toEqual([expect.objectContaining({ outcome: "failure", errorCode: "provider_unavailable", provider: "onepassword" })]);
  });

  it("per-vault health says which 1Password connections hold the provider's token, showing neither", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expect(vault.status).toBe(201);
    const [application] = await server.db.insert(toolApplications).values({ companyId: f.companyId, name: "1Password", type: "rest_api" }).returning();
    const connection = async (name: string, token: string) => {
      const credential = await f.board("POST", `/companies/${f.companyId}/secrets`, { name: `${name} credential`, provider: "local_encrypted", value: token });
      expect(credential.status, JSON.stringify(credential.body)).toBe(201);
      await server.db.insert(toolConnections).values({
        companyId: f.companyId, applicationId: application!.id, name, uid: randomUUID(), transport: "rest_api", authKind: "api_key",
        status: "active", enabled: true,
        config: { sourceTemplateKey: "1password", connectionMethodKey: "service-account", url: "https://my.1password.com/" },
        credentialSecretRefs: [{ secretId: credential.body.id, configPath: "credentials.authorization" }],
      });
    };
    await connection("Holds the provider's token", FIXTURE_TOKEN);
    await connection("Holds another token", "integration-fixture-other-token");
    // Without the refused-items list the vault is not read, and the connections are still compared.
    f.ready({ denied: undefined });
    const health = await f.board("POST", `/secret-provider-configs/${vault.body.id}/health`);
    expect(health.status, JSON.stringify(health.body)).toBe(200);
    expect(health.body).toMatchObject({
      status: "error",
      details: { code: "provider_unavailable", onePassword: { tokenPresent: true, deniedItemsPresent: false, vaultMapped: true, vaultVisible: false } },
    });
    const byName = Object.fromEntries((health.body.details.onePassword.connections as any[]).map((entry) => [entry.name, entry.credentialIsProviderToken]));
    expect(byName).toEqual({ "Holds the provider's token": true, "Holds another token": false });
    const text = JSON.stringify(health.body);
    expect(text).not.toContain(FIXTURE_TOKEN);
    expect(text).not.toContain(sha256(FIXTURE_TOKEN));
  });

  it("per-vault health never reads a 1Password connection's credential that names another company's secret", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expect(vault.status).toBe(201);
    // Another company's secret, named by this company's 1Password connection as its credential. Nothing in the
    // product writes such a row, so it is written straight into the database.
    const [foreignSecret] = await server.db.insert(companySecrets).values({
      companyId: f.foreignCompanyId, scope: "company", provider: "local_encrypted", status: "active", managedMode: "paperclip_managed",
      name: "Another company's credential", key: "another-company-credential", latestVersion: 1,
    }).returning();
    await server.db.insert(companySecretVersions).values({
      secretId: foreignSecret!.id, version: 1, status: "current", material: { scheme: "fixture" }, valueSha256: sha256("fixture"),
      fingerprintSha256: sha256("fixture"),
    });
    const [application] = await server.db.insert(toolApplications).values({ companyId: f.companyId, name: "1Password", type: "rest_api" }).returning();
    await server.db.insert(toolConnections).values({
      companyId: f.companyId, applicationId: application!.id, name: "Names another company's secret", uid: randomUUID(), transport: "rest_api",
      authKind: "api_key", status: "active", enabled: true,
      config: { sourceTemplateKey: "1password", connectionMethodKey: "service-account", url: "https://my.1password.com/" },
      credentialSecretRefs: [{ secretId: foreignSecret!.id, configPath: "credentials.authorization" }],
    });
    const health = await f.board("POST", `/secret-provider-configs/${vault.body.id}/health`);
    expect(health.status, JSON.stringify(health.body)).toBe(200);
    expect(health.body.details.onePassword.connections).toEqual([
      expect.objectContaining({ name: "Names another company's secret", credentialIsProviderToken: null }),
    ]);
    // The other company's secret was not resolved: no access record, under either company.
    expect(await server.db.select().from(secretAccessEvents).where(eq(secretAccessEvents.secretId, foreignSecret!.id))).toEqual([]);
  });

  it("records one creation for a field: linking it again returns the pointer and records none", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expect(vault.status).toBe(201);
    const pointer = await f.linkedEarlier(vault.body.id);
    // The field is already linked, so the link returns that pointer before any call to 1Password.
    const again = await f.link(vault.body.id, ref(ITEM));
    expect(again.status, JSON.stringify(again.body)).toBe(201);
    expect(again.body.id).toBe(pointer.id);
    const activity = await f.board("GET", `/companies/${f.companyId}/activity?entityType=secret&entityId=${pointer.id}`);
    expect(activity.status, JSON.stringify(activity.body)).toBe(200);
    expect((activity.body as Array<{ action: string }>).filter((entry) => entry.action === "secret.created")).toEqual([]);
    expect(await f.listed()).toEqual([expect.objectContaining({ id: pointer.id })]);
  });

  it("is link only: it refuses values, rotations, relinks and renames, and keeps the pointer as it was", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expectRefusal(await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: "A new value", provider: "onepassword", providerConfigId: vault.body.id, value: "fixture-value",
    }), 422, "invalid_request", REFUSALS.linkOnly);
    // A reference by names or titles is refused; only ids link.
    expectRefusal(await f.link(vault.body.id, "op://Fixture Vault/Fixture Item/password"), 422, "invalid_request", REFUSALS.invalidReference);
    // So is another provider's reference, such as an AWS ARN.
    expectRefusal(await f.link(vault.body.id, AWS_ARN), 422, "invalid_request", REFUSALS.invalidReference);
    expect(await f.listed()).toEqual([]);

    const pointer = await f.linkedEarlier(vault.body.id);
    expectRefusal(await f.board("POST", `/secrets/${pointer.id}/rotate`, { value: "fixture-new-value" }), 422, "invalid_request", REFUSALS.linkOnly);
    expectRefusal(await f.board("POST", `/secrets/${pointer.id}/rotate`, { externalRef: ref(OTHER_ITEM) }), 422, "invalid_request", REFUSALS.relink);
    // Saving the same reference again is not a rotation, and none is recorded.
    expectRefusal(await f.board("POST", `/secrets/${pointer.id}/rotate`, { externalRef: ref(ITEM) }), 422, "invalid_request", REFUSALS.nothingToRotate);
    expectRefusal(await f.board("PATCH", `/secrets/${pointer.id}`, { externalRef: ref(OTHER_ITEM) }), 422, "invalid_request", REFUSALS.relink);
    expectRefusal(await f.board("PATCH", `/secrets/${pointer.id}`, { name: "A friendlier name" }), 422, "invalid_request", REFUSALS.relink);
    expect(await f.listed()).toEqual([expect.objectContaining({
      id: pointer.id, name: pointer.name, key: pointer.key, externalRef: ref(ITEM), latestVersion: 1, providerConfigId: vault.body.id,
    })]);
    // Listing a vault for import is the board's alone.
    expect((await f.agent("POST", `/companies/${f.companyId}/secrets/remote-import/preview`, { providerConfigId: vault.body.id })).status).toBe(403);
  });

  it("refuses a 1Password reference under any other provider that takes links, before any row is written", async () => {
    const f = await company();
    f.ready();
    const onePasswordVault = await f.createVault();
    const awsVault = await f.createAwsVault();
    expect(awsVault.status, JSON.stringify(awsVault.body)).toBe(201);
    const linkUnder = (provider: string, providerConfigId: string | null, externalRef: string) =>
      f.board("POST", `/companies/${f.companyId}/secrets`, {
        name: "Deploy key", provider, providerConfigId, managedMode: "external_reference", externalRef,
      });
    // Under a ready AWS vault: refused with the one fixed message, and no row, not even a reserved one, is written.
    const underAws = await linkUnder("aws_secrets_manager", awsVault.body.id, ref(ITEM));
    expect(underAws.status, JSON.stringify(underAws.body)).toBe(422);
    expect(underAws.body).toMatchObject({ error: ELSEWHERE });
    // Under Vault, which keeps any reference it is given as metadata: refused the same way.
    const underStub = await linkUnder("vault", null, ref(ITEM));
    expect(underStub.status, JSON.stringify(underStub.body)).toBe(422);
    expect(underStub.body).toMatchObject({ error: ELSEWHERE });
    // Paperclip's own store takes no link at all, and says so, as before.
    const underLocal = await linkUnder("local_encrypted", null, ref(ITEM));
    expect(underLocal.status, JSON.stringify(underLocal.body)).toBe(400);
    expect(underLocal.body).toMatchObject({ error: "local_encrypted does not support external reference secrets" });
    // A provider vault of another provider is refused for the one named, as before.
    const crossed = await linkUnder("aws_secrets_manager", onePasswordVault.body.id, AWS_ARN);
    expect(crossed.status, JSON.stringify(crossed.body)).toBe(422);
    expect(crossed.body).toMatchObject({ error: "Provider vault must match the secret provider" });
    expect(await server.db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId))).toEqual([]);
  });

  it("refuses a 1Password reference as the new reference of another provider's link, and keeps the link as it was", async () => {
    const f = await company();
    f.ready();
    const awsVault = await f.createAwsVault();
    const linked = await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: "Deploy key", provider: "aws_secrets_manager", providerConfigId: awsVault.body.id, managedMode: "external_reference",
      externalRef: AWS_ARN,
    });
    expect(linked.status, JSON.stringify(linked.body)).toBe(201);
    const rotated = await f.board("POST", `/secrets/${linked.body.id}/rotate`, { externalRef: ref(ITEM) });
    expect(rotated.status, JSON.stringify(rotated.body)).toBe(422);
    expect(rotated.body).toMatchObject({ error: ELSEWHERE });
    const [kept] = await server.db.select().from(companySecrets).where(eq(companySecrets.id, linked.body.id));
    expect(kept).toMatchObject({ provider: "aws_secrets_manager", externalRef: AWS_ARN, latestVersion: 1 });
    const versions = await server.db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, linked.body.id));
    expect(versions).toHaveLength(1);
  });

  it("refuses a 1Password reference as a personal value under another provider, before any row is written", async () => {
    const f = await company();
    f.ready();
    const awsVault = await f.createAwsVault();
    expect(awsVault.status, JSON.stringify(awsVault.body)).toBe(201);
    const defineUnder = async (key: string, provider: string, providerConfigId: string | null) => {
      const definition = await f.board("POST", `/companies/${f.companyId}/user-secret-definitions`, {
        key, name: "Personal key", provider, providerConfigId, managedMode: "external_reference",
      });
      expect(definition.status, JSON.stringify(definition.body)).toBe(201);
      return definition.body.id as string;
    };
    const setValue = (definitionId: string, externalRef: string) =>
      f.board("POST", `/companies/${f.companyId}/me/user-secrets`, { definitionId, externalRef });
    const rowsOf = (definitionId: string) => server.db.select().from(companySecrets).where(and(
      eq(companySecrets.companyId, f.companyId),
      eq(companySecrets.ownerUserId, f.responsibleUserId!),
      eq(companySecrets.userSecretDefinitionId, definitionId),
    ));
    const versionsOfCompany = () => server.db.select({ id: companySecretVersions.id }).from(companySecretVersions)
      .innerJoin(companySecrets, eq(companySecretVersions.secretId, companySecrets.id))
      .where(eq(companySecrets.companyId, f.companyId));

    // An external-reference definition under a ready AWS vault: refused with the one fixed message, and no row, not even
    // a reserved one, and no version is written for this owner and definition.
    const underAws = await defineUnder("FIXTURE_AWS_PERSONAL_KEY", "aws_secrets_manager", awsVault.body.id);
    const refused = await setValue(underAws, ref(ITEM));
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body).toMatchObject({ error: ELSEWHERE });
    expect(await rowsOf(underAws)).toEqual([]);
    expect(await versionsOfCompany()).toEqual([]);
    // Under Vault, which keeps any reference it is given as metadata: refused the same way.
    const underStub = await defineUnder("FIXTURE_STUB_PERSONAL_KEY", "vault", null);
    const refusedStub = await setValue(underStub, ref(ITEM));
    expect(refusedStub.status, JSON.stringify(refusedStub.body)).toBe(422);
    expect(refusedStub.body).toMatchObject({ error: ELSEWHERE });
    expect(await rowsOf(underStub)).toEqual([]);
    expect(await versionsOfCompany()).toEqual([]);
    // The refusal left nothing behind: the same owner can still set the same definition to an AWS reference.
    const accepted = await setValue(underAws, AWS_ARN);
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(201);
    expect(await rowsOf(underAws)).toEqual([expect.objectContaining({ externalRef: AWS_ARN, provider: "aws_secrets_manager", latestVersion: 1 })]);
  });

  it("refuses a 1Password reference in an import commit under another provider as that row's error, and writes nothing for it", async () => {
    const f = await company();
    f.ready();
    const awsVault = await f.createAwsVault();
    expect(awsVault.status, JSON.stringify(awsVault.body)).toBe(201);
    const commit = (secrets: Array<Record<string, unknown>>) =>
      f.board("POST", `/companies/${f.companyId}/secrets/remote-import`, { providerConfigId: awsVault.body.id, secrets });
    const rowsWith = (externalRef: string) => server.db.select().from(companySecrets)
      .where(and(eq(companySecrets.companyId, f.companyId), eq(companySecrets.externalRef, externalRef)));
    // One row, an `op://` reference: its own error with the fixed message, nothing imported and nothing written.
    const only = await commit([{ externalRef: ref(ITEM) }]);
    expect(only.status, JSON.stringify(only.body)).toBe(200);
    expect(only.body).toMatchObject({
      importedCount: 0, skippedCount: 0, errorCount: 1,
      results: [{ externalRef: ref(ITEM), status: "error", reason: ELSEWHERE, secretId: null }],
    });
    expect(await rowsWith(ref(ITEM))).toEqual([]);
    expect(await server.db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId))).toEqual([]);
    // Beside it, the other rows behave as they do today: an AWS reference is imported.
    const mixed = await commit([{ externalRef: ref(OTHER_ITEM) }, { externalRef: AWS_ARN }]);
    expect(mixed.status, JSON.stringify(mixed.body)).toBe(200);
    expect(mixed.body).toMatchObject({
      importedCount: 1, skippedCount: 0, errorCount: 1,
      results: [
        { externalRef: ref(OTHER_ITEM), status: "error", reason: ELSEWHERE, secretId: null },
        { externalRef: AWS_ARN, status: "imported", reason: null },
      ],
    });
    expect(await rowsWith(ref(OTHER_ITEM))).toEqual([]);
    expect(await rowsWith(AWS_ARN)).toEqual([expect.objectContaining({ provider: "aws_secrets_manager", providerConfigId: awsVault.body.id })]);
    expect(await server.db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId))).toHaveLength(1);
  });

  it("refuses a 1Password reference in an import commit under another provider even when its name is already taken", async () => {
    const f = await company();
    f.ready();
    const awsVault = await f.createAwsVault();
    expect(awsVault.status, JSON.stringify(awsVault.body)).toBe(201);
    const linked = await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: "Deploy key", provider: "aws_secrets_manager", providerConfigId: awsVault.body.id, managedMode: "external_reference",
      externalRef: AWS_ARN,
    });
    expect(linked.status, JSON.stringify(linked.body)).toBe(201);
    const rows = () => server.db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId));
    const before = await rows();
    expect(before).toHaveLength(1);
    const reply = await f.board("POST", `/companies/${f.companyId}/secrets/remote-import`, {
      providerConfigId: awsVault.body.id, secrets: [{ externalRef: ref(ITEM), name: "Deploy key" }],
    });
    expect(reply.status, JSON.stringify(reply.body)).toBe(200);
    expect(reply.body).toMatchObject({
      importedCount: 0, skippedCount: 0, errorCount: 1,
      results: [{ externalRef: ref(ITEM), name: "Deploy key", status: "error", reason: ELSEWHERE, secretId: null }],
    });
    expect(await rows()).toEqual(before);
  });

  it("says in the providers list which providers list their vault's entries for import: AWS and 1Password", async () => {
    const f = await company();
    f.ready();
    const providers = await f.board("GET", `/companies/${f.companyId}/secret-providers`);
    expect(providers.status).toBe(200);
    const listing = (providers.body as Array<{ id: string; listsRemoteSecrets?: boolean }>)
      .filter((provider) => provider.listsRemoteSecrets === true).map((provider) => provider.id);
    expect(listing.sort()).toEqual(["aws_secrets_manager", "onepassword"]);
    expect(providers.body).toHaveLength(5);
  });

  it("refuses a link to the company's 1Password vault in warning, before any call", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    const warning = await f.board("PATCH", `/secret-provider-configs/${vault.body.id}`, { status: "warning" });
    expect(warning.status, JSON.stringify(warning.body)).toBe(200);
    expect((await f.board("GET", `/secret-provider-configs/${vault.body.id}`)).body).toMatchObject({ status: "warning" });
    expectRefusal(await f.link(vault.body.id, ref(ITEM)), 503, "provider_unavailable", REFUSALS.vaultNotReady);
    expect(await f.listed()).toEqual([]);
  });

  it("refuses a vault the company is not mapped to, before any call", async () => {
    const f = await company();
    const otherCompanyId = f.foreignCompanyId;
    // Another company is mapped to the other vault; that gives this company nothing.
    f.ready({ vaults: `${f.companyId}:${VAULT},${otherCompanyId}:${OTHER_VAULT}` });
    expectRefusal(await f.createVault(OTHER_VAULT), 422, "access_denied", REFUSALS.notMapped);
    const vault = await f.createVault();
    expect(vault.status).toBe(201);
    expectRefusal(await f.board("PATCH", `/secret-provider-configs/${vault.body.id}`, { config: { vaultId: OTHER_VAULT } }),
      422, "access_denied", REFUSALS.notMapped);
    expectRefusal(await f.link(vault.body.id, ref(ITEM, "credential", OTHER_VAULT)), 403, "access_denied", REFUSALS.notMapped);

    // The operator maps this company to another vault: its pointers in the old vault are not bound or served.
    const pointer = await f.linkedEarlier(vault.body.id);
    expect((await f.bindToAgent(pointer.id)).status).toBe(200);
    f.ready({ vaults: `${f.companyId}:${OTHER_VAULT}` });
    expectRefusal(await f.bindToProject(pointer.id), 403, "access_denied", REFUSALS.notMapped);
    expectRefusal(await f.link(vault.body.id, ref(OTHER_ITEM)), 403, "access_denied", REFUSALS.notMapped);
    expectRefusal(await f.agent("POST", `/agents/me/secrets/${encodeURIComponent(pointer.key)}/value`), 403, "access_denied", REFUSALS.notMapped);
    const events = await f.board("GET", `/secrets/${pointer.id}/access-events`);
    expect(events.body).toEqual([expect.objectContaining({ outcome: "failure", errorCode: "access_denied" })]);
  });

  it("refuses a refused item id before any call, when linking, binding and reading", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expectRefusal(await f.link(vault.body.id, ref(REFUSED_ITEM)), 403, "access_denied", REFUSALS.refusedItem);
    expectRefusal(await f.link(vault.body.id, ref(REFUSED_ITEM.toUpperCase())), 403, "access_denied", REFUSALS.refusedItem);
    expect(await f.listed()).toEqual([]);

    // An item the operator refuses after it was linked and bound.
    const pointer = await f.linkedEarlier(vault.body.id);
    expect((await f.bindToAgent(pointer.id)).status).toBe(200);
    f.ready({ denied: `${REFUSED_ITEM},${ITEM}` });
    expectRefusal(await f.bindToProject(pointer.id), 403, "access_denied", REFUSALS.refusedItem);
    const read = await f.agent("POST", `/agents/me/secrets/${encodeURIComponent(pointer.key)}/value`);
    expectRefusal(read, 403, "access_denied", REFUSALS.refusedItem);
    expect(read.body).not.toHaveProperty("value");
    // The access record holds the safe code, not `provider_error`.
    const events = await f.board("GET", `/secrets/${pointer.id}/access-events`);
    expect(events.body).toEqual([expect.objectContaining({ outcome: "failure", errorCode: "access_denied", provider: "onepassword" })]);
  });

  it("uses only `latest`: a pinned version is refused when linking, binding and rotating", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expectRefusal(await f.link(vault.body.id, ref(ITEM), { providerVersionRef: "3" }), 422, "invalid_request", REFUSALS.pinnedVersion);
    expect(await f.listed()).toEqual([]);
    const pointer = await f.linkedEarlier(vault.body.id);
    expectRefusal(await f.bindToAgent(pointer.id, 1), 422, "invalid_request", REFUSALS.pinnedVersion);
    expectRefusal(await f.bindToProject(pointer.id, 1), 422, "invalid_request", REFUSALS.pinnedVersion);
    expectRefusal(await f.board("POST", `/secrets/${pointer.id}/rotate`, { providerVersionRef: "2" }), 422, "invalid_request", REFUSALS.pinnedVersion);
    expect((await f.bindToProject(pointer.id, "latest")).status).toBe(200);
  });

  it("a disabled provider vault serves nothing, and the access record holds the safe code", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    const pointer = await f.linkedEarlier(vault.body.id);
    expect((await f.bindToAgent(pointer.id)).status).toBe(200);
    const disabled = await f.board("PATCH", `/secret-provider-configs/${vault.body.id}`, { status: "disabled" });
    expect(disabled.status, JSON.stringify(disabled.body)).toBe(200);
    expectRefusal(await f.agent("POST", `/agents/me/secrets/${encodeURIComponent(pointer.key)}/value`), 503, "provider_unavailable", REFUSALS.vaultNotReady);
    expectRefusal(await f.bindToProject(pointer.id), 503, "provider_unavailable", REFUSALS.vaultNotReady);
    const events = await f.board("GET", `/secrets/${pointer.id}/access-events`);
    expect(events.body).toEqual([expect.objectContaining({ outcome: "failure", errorCode: "provider_unavailable", provider: "onepassword" })]);
  });

  it("never uses another company's provider vault", async () => {
    const f = await company();
    f.ready({ vaults: `${f.companyId}:${VAULT},${f.foreignCompanyId}:${VAULT}` });
    const [foreignVault] = await server.db.insert(companySecretProviderConfigs).values({
      companyId: f.foreignCompanyId, provider: "onepassword", displayName: "Another company's vault", status: "ready", config: { vaultId: VAULT },
    }).returning();
    expectRefusal(await f.link(foreignVault!.id, ref(ITEM)), 503, "provider_unavailable", REFUSALS.vaultNotReady);
    expect((await f.board("POST", `/secret-provider-configs/${foreignVault!.id}/health`)).status).toBe(404);
    expect(await f.listed()).toEqual([]);
  });

  it("never reads another company's 1Password vault by its id: an import, a link and a removal that name it", async () => {
    const f = await company();
    f.ready({ vaults: `${f.companyId}:${VAULT},${f.foreignCompanyId}:${OTHER_VAULT}` });
    const [foreignVault] = await server.db.insert(companySecretProviderConfigs).values({
      companyId: f.foreignCompanyId, provider: "onepassword", displayName: "Another company's vault", status: "ready",
      config: { vaultId: OTHER_VAULT },
    }).returning();
    const unknownVaultId = randomUUID();
    const foreignRef = ref(ITEM, "credential", OTHER_VAULT);
    // An import that names the other company's vault gets the reply an id naming no vault gets: it does not show that the
    // vault exists, and it is refused before any call (a call would reach the worker, where the SDK refuses the fixture
    // token with `access_denied`).
    const preview = (providerConfigId: string) =>
      f.board("POST", `/companies/${f.companyId}/secrets/remote-import/preview`, { providerConfigId });
    const commit = (providerConfigId: string) =>
      f.board("POST", `/companies/${f.companyId}/secrets/remote-import`, { providerConfigId, secrets: [{ externalRef: foreignRef }] });
    for (const send of [preview, commit]) {
      const foreign = await send(foreignVault!.id);
      const unknown = await send(unknownVaultId);
      expect(unknown.status, JSON.stringify(unknown.body)).toBe(404);
      expect({ status: foreign.status, body: foreign.body }).toEqual({ status: unknown.status, body: unknown.body });
    }
    // A link that names it is refused before any call, as a missing vault is.
    expectRefusal(await f.link(foreignVault!.id, foreignRef), 503, "provider_unavailable", REFUSALS.vaultNotReady);
    expect(await f.listed()).toEqual([]);
    // A pointer of this company whose row names the other company's vault (no route writes one, so it is written straight
    // into the database) is removed without that vault being read or used: unlinking never calls 1Password.
    const pointer = await f.linkedEarlier(foreignVault!.id);
    const removed = await f.board("DELETE", `/secrets/${pointer.id}`);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    expect(await f.listed()).toEqual([]);
    const [kept] = await server.db.select().from(companySecretProviderConfigs).where(eq(companySecretProviderConfigs.id, foreignVault!.id));
    expect(kept).toMatchObject({ companyId: f.foreignCompanyId, status: "ready", config: { vaultId: OTHER_VAULT } });
  });

  it("bounds a company's listings: the hourly budget is refused before any call once used", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    const preview = () => f.board("POST", `/companies/${f.companyId}/secrets/remote-import/preview`, { providerConfigId: vault.body.id });
    // Each listing reaches the worker, where the SDK refuses the fixture token before any network request: a credential
    // problem, with the fixed message. A failed listing is not kept, so each request is a new read, counted.
    for (let i = 0; i < 20; i += 1) {
      expectRefusal(await preview(), 403, "access_denied", REFUSALS.tokenRefused);
    }
    expectRefusal(await preview(), 429, "throttled", REFUSALS.budget);
  }, 180_000);

  it("bounds a company's runtime reads: past the hourly ceiling an agent's read is refused before any call", async () => {
    const f = await company();
    f.ready();
    const vault = await f.createVault();
    expect(vault.status, JSON.stringify(vault.body)).toBe(201);
    const pointer = await f.linkedEarlier(vault.body.id);
    expect((await f.bindToAgent(pointer.id)).status).toBe(200);
    // The operator's ceiling, set low here; it is read on every runtime read.
    process.env[RUN_READS_PER_HOUR] = "2";
    try {
      const read = () => f.agent("POST", `/agents/me/secrets/${encodeURIComponent(pointer.key)}/value`);
      // Each of the first two reaches the worker, where the SDK refuses the fixture token before any network request.
      for (let i = 0; i < 2; i += 1) expectRefusal(await read(), 403, "access_denied", REFUSALS.tokenRefused);
      expectRefusal(await read(), 429, "throttled", REFUSALS.runBudget);
    } finally {
      delete process.env[RUN_READS_PER_HOUR];
    }
    const events = await f.board("GET", `/secrets/${pointer.id}/access-events`);
    expect((events.body as Array<{ errorCode: string | null }>).map((event) => event.errorCode).sort())
      .toEqual(["access_denied", "access_denied", "throttled"]);
  }, 180_000);

  it("is company scope only: a user's own secret is never a 1Password pointer", async () => {
    const f = await company();
    f.ready();
    expectRefusal(await f.board("POST", `/companies/${f.companyId}/user-secret-definitions`, {
      key: "FIXTURE_PERSONAL_KEY", name: "Personal key", provider: "onepassword", managedMode: "external_reference",
    }), 422, "invalid_request", REFUSALS.companyScopeOnly);
  });
});
