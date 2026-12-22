/**
 * The `onepassword` secrets provider against a real 1Password account, through the server's real HTTP routes and a
 * real database. It runs only with `PAPERCLIP_ONEPASSWORD_LIVE=1`. `PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN` (the service
 * account token) must already be in the environment, put there by a secret store; it is never typed into a command.
 * From the repository root:
 *
 *   PAPERCLIP_ONEPASSWORD_LIVE=1 \
 *   PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID=<26-character id of a vault the token can read and write> \
 *   pnpm --filter @paperclipai/server exec vitest run src/__tests__/onepassword-secrets-provider.live.integration.test.ts
 *
 * The token needs Read Items and Write Items on that vault. The test makes its own synthetic items (titles start with
 * `paperclip-provider-live-`) with the 1Password SDK, blanks fields of one of them, links and reads them only through
 * the server's routes, and archives every item it made at the end. It touches no other item. It prints nothing but safe codes it has checked,
 * never a value, the token or any text from 1Password.
 *
 * What it settles: linking by ids, with one verifying read; a field in a section; an agent's read through its binding,
 * with its access record; three cold reads in a row; a 61,440-byte field; a reference made of ids resolving by id when
 * another field's label equals that id; an archived item; a refused item; listing for import; per-vault health; a
 * blank field, at linking and when a linked field becomes blank; and a failure of the whole call (a token 1Password
 * refuses) as a safe code that never shows the token.
 */
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { join } from "node:path";
import {
  AuthExpiredError, createClient, DesktopSessionExpiredError, ItemCategory, ItemFieldType, RateLimitExceededError, type Client,
} from "@1password/sdk";
import { companyMemberships, principalPermissionGrants } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const TOKEN_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN";
// Read before the imports above run: the server's modules move the token out of the environment while they load.
const environmentToken = vi.hoisted(() => process.env.PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN);

const live = process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1";
const VAULTS_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS";
const DENIED_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS";
const SAVED_ENV = [
  "PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", TOKEN_ENV, VAULTS_ENV, DENIED_ENV,
] as const;
const LARGE_FIELD_BYTES = 61_440;
// How a blank field is refused: as blank, or as not found when 1Password leaves an empty field out of the item.
const BLANK_CODES = ["invalid_request", "not_found"];
const SAFE_CODES = ["not_found", "invalid_request", "throttled", "access_denied", "provider_unavailable"];

const sha256 = (text: string) => createHash("sha256").update(text, "utf8").digest("hex");

type Reply = { status: number; body: any };

/**
 * A setup or cleanup step that calls the 1Password SDK directly. Its error is never shown, nor passed on as a cause:
 * only the step's name and, when the error is one of the SDK's own error classes, that class's name.
 */
async function sdkStep<T>(step: string, run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (error) {
    const kind = error instanceof RateLimitExceededError ? "RateLimitExceededError"
      : error instanceof AuthExpiredError ? "AuthExpiredError"
        : error instanceof DesktopSessionExpiredError ? "DesktopSessionExpiredError"
          : "an error";
    throw new Error(`The live test's 1Password step "${step}" failed with ${kind}.`);
  }
}

/** A failure message holds only a reply's safe code, checked against the fixed list; never its text. */
function codeOf(reply: Reply): string {
  const code = reply.body?.details?.code;
  return typeof code === "string" && SAFE_CODES.includes(code) ? `code ${code}` : "no safe code";
}

describe.skipIf(!live)("onepassword secrets provider LIVE, through the real routes", () => {
  const token = environmentToken?.trim() ?? "";
  const vaultId = process.env.PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID?.trim().toLowerCase() ?? "";
  const runTag = `paperclip-provider-live-${randomBytes(4).toString("hex")}`;
  const saved = new Map<string, string | undefined>();
  const created: string[] = [];
  const values = {
    plain: `live-${randomBytes(16).toString("hex")}`,
    nested: `live-nested-${randomBytes(16).toString("hex")}`,
    byId: `live-by-id-${randomBytes(16).toString("hex")}`,
    byLabel: `live-by-label-${randomBytes(16).toString("hex")}`,
    large: randomBytes(LARGE_FIELD_BYTES).toString("base64url").slice(0, LARGE_FIELD_BYTES),
    login: `live-login-${randomBytes(16).toString("hex")}`,
  };
  const ids = { plain: "", lookalike: "", large: "", archived: "", refused: "", login: "" };
  let client: Client;
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId = "";
  let agentId = "";
  let providerConfigId = "";
  let board: (method: string, path: string, body?: unknown) => Promise<Reply>;
  let agent: (method: string, path: string, body?: unknown) => Promise<Reply>;

  const reference = (itemId: string, fieldId: string, sectionId?: string) =>
    sectionId ? `op://${vaultId}/${itemId}/${sectionId}/${fieldId}` : `op://${vaultId}/${itemId}/${fieldId}`;
  const link = (externalRef: string) => board("POST", `/companies/${companyId}/secrets`, {
    name: "A name the caller chose", provider: "onepassword", providerConfigId, managedMode: "external_reference", externalRef,
  });
  const bindToAgent = (secretIds: string[]) => board("PATCH", `/agents/${agentId}`, {
    adapterConfig: { env: Object.fromEntries(secretIds.map((secretId, index) => [`LIVE_KEY_${index}`, { type: "secret_ref", secretId, version: "latest" }])) },
  });
  const read = (key: string) => agent("POST", `/agents/me/secrets/${encodeURIComponent(key)}/value`);

  beforeAll(async () => {
    if (!token || !/^[a-z0-9]{26}$/.test(vaultId)) {
      throw new Error(`Set ${TOKEN_ENV} and PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID (26 letters and digits).`);
    }
    for (const name of SAVED_ENV) saved.set(name, process.env[name]);
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");

    client = await sdkStep("sign in", () =>
      createClient({ auth: token, integrationName: "Paperclip provider live test", integrationVersion: "1.0.0" }));
    const make = async (title: string, category: ItemCategory, fields: Array<{ id: string; title: string; value: string; sectionId?: string }>,
      sections: Array<{ id: string; title: string }> = []) => {
      const item = await sdkStep(`create the ${title} item`, () => client.items.create({
        vaultId, category, title: `${runTag} ${title}`, sections,
        fields: fields.map((field) => ({ ...field, fieldType: ItemFieldType.Concealed })),
      }));
      created.push(item.id);
      return item.id;
    };
    ids.plain = await make("plain", ItemCategory.SecureNote, [
      { id: "credential", title: "credential", value: values.plain },
      { id: "nested", title: "nested", value: values.nested, sectionId: "livesection" },
    ], [{ id: "livesection", title: "Live section" }]);
    // The id-versus-label case: one field's label equals the other field's id.
    ids.lookalike = await make("id versus label", ItemCategory.SecureNote, [
      { id: "labelfield", title: "targetid", value: values.byLabel },
      { id: "targetid", title: "something else", value: values.byId },
    ]);
    ids.large = await make("large field", ItemCategory.SecureNote, [{ id: "large", title: "large", value: values.large }]);
    ids.archived = await make("archived", ItemCategory.Login, [{ id: "password", title: "password", value: values.plain }]);
    await sdkStep("archive the archived item", () => client.items.archive(vaultId, ids.archived));
    ids.refused = await make("refused", ItemCategory.Login, [{ id: "password", title: "password", value: values.plain }]);
    ids.login = await make("listed", ItemCategory.Login, [{ id: "password", title: "password", value: values.login }]);

    const fixture = await server.fixture({ connectionScenario: "fresh" });
    companyId = fixture.companyId;
    agentId = fixture.agentId;
    const userId = fixture.responsibleUserId!;
    await server.db.update(companyMemberships).set({ membershipRole: "admin" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    await server.db.insert(principalPermissionGrants).values({
      companyId, principalType: "user", principalId: userId, permissionKey: "agents:configure", grantedByUserId: userId,
    });
    process.env[VAULTS_ENV] = `${companyId}:${vaultId}`;
    process.env[DENIED_ENV] = ids.refused;
    const cookie = await server.humanSession(userId);
    const agentToken = createLocalAgentJwt(agentId, companyId, "paperclip_runner", fixture.runId);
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
    board = (method, path, body) => send({ cookie, origin: server.apiUrl }, method, path, body);
    agent = (method, path, body) => send({ Authorization: `Bearer ${agentToken}`, "X-Paperclip-Run-Id": fixture.runId }, method, path, body);

    const vault = await board("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "onepassword", displayName: "Live 1Password vault", status: "ready", config: { vaultId },
    });
    expect(vault.status, codeOf(vault)).toBe(201);
    providerConfigId = vault.body.id;
  }, 180_000);

  afterAll(async () => {
    try {
      // At most the six items this run made. A failed archive is reported by its step and class name only.
      const failures: string[] = [];
      for (const itemId of created) {
        if (itemId === ids.archived || !client) continue;
        await sdkStep("archive an item this run made", () => client.items.archive(vaultId, itemId))
          .catch((error: Error) => { failures.push(error.message); });
      }
      if (failures.length) console.warn(`[live] ${failures.length} item(s) not archived: ${failures[0]}`);
    } finally {
      try { await server?.close(); }
      finally {
        for (const [name, value] of saved) {
          if (value === undefined) delete process.env[name];
          else process.env[name] = value;
        }
      }
    }
  }, 180_000);

  it("links a field by ids with one verifying read, and an agent reads it through its binding, with its access record", async () => {
    const linked = await link(reference(ids.plain, "credential"));
    expect(linked.status, codeOf(linked)).toBe(201);
    expect(linked.body).toMatchObject({ provider: "onepassword", externalRef: reference(ids.plain, "credential"), name: reference(ids.plain, "credential") });
    expect(linked.body.key).toMatch(new RegExp(`^op\\.${ids.plain}\\.credential\\.[0-9a-f]{12}$`));
    expect(JSON.stringify(linked.body)).not.toContain(runTag);
    // One pointer per field: a second link answers with the same row.
    const again = await link(reference(ids.plain, "credential"));
    expect(again.body.id).toBe(linked.body.id);
    const nested = await link(reference(ids.plain, "nested", "livesection"));
    expect(nested.status, codeOf(nested)).toBe(201);

    expect((await bindToAgent([linked.body.id, nested.body.id])).status).toBe(200);
    for (let i = 0; i < 3; i += 1) {
      // Three cold reads in a row: each a new worker and a new SDK client.
      const reply = await read(linked.body.key);
      expect(reply.status, codeOf(reply)).toBe(200);
      expect(sha256(reply.body.value)).toBe(sha256(values.plain));
    }
    const inSection = await read(nested.body.key);
    expect(inSection.status).toBe(200);
    expect(sha256(inSection.body.value)).toBe(sha256(values.nested));

    const events = await board("GET", `/secrets/${linked.body.id}/access-events`);
    expect(events.body).toHaveLength(3);
    expect(events.body).toEqual(Array(3).fill(expect.objectContaining({ outcome: "success", provider: "onepassword", consumerType: "agent_api" })));
  }, 180_000);

  it("two links of one field at once end on one row", async () => {
    const [first, second] = await Promise.all([link(reference(ids.lookalike, "labelfield")), link(reference(ids.lookalike, "labelfield"))]);
    expect([first.status, second.status], `${codeOf(first)} ${codeOf(second)}`).toEqual([201, 201]);
    expect(second.body.id).toBe(first.body.id);
    const listed = await board("GET", `/companies/${companyId}/secrets`);
    expect((listed.body as Array<{ externalRef: string | null }>).filter((secret) => secret.externalRef === reference(ids.lookalike, "labelfield")))
      .toHaveLength(1);
  }, 180_000);

  it("a 61,440-byte field links and reads whole", async () => {
    const linked = await link(reference(ids.large, "large"));
    expect(linked.status, codeOf(linked)).toBe(201);
    expect((await bindToAgent([linked.body.id])).status).toBe(200);
    const reply = await read(linked.body.key);
    expect(reply.status).toBe(200);
    expect(Buffer.byteLength(reply.body.value, "utf8")).toBe(LARGE_FIELD_BYTES);
    expect(sha256(reply.body.value)).toBe(sha256(values.large));
  }, 180_000);

  it("a reference made of ids reads by id when another field's label equals that id", async () => {
    const linked = await link(reference(ids.lookalike, "targetid"));
    expect(linked.status, codeOf(linked)).toBe(201);
    expect((await bindToAgent([linked.body.id])).status).toBe(200);
    const reply = await read(linked.body.key);
    // If this fails, provider_resolve must read the item and pick the field by id instead of using resolveAll.
    expect(reply.status).toBe(200);
    expect(sha256(reply.body.value)).toBe(sha256(values.byId));
  }, 180_000);

  it("an archived item does not link, and a refused item is refused before any call", async () => {
    const archived = await link(reference(ids.archived, "password"));
    expect(archived.status, codeOf(archived)).toBe(404);
    expect(archived.body).toMatchObject({ details: { code: "not_found", provider: "onepassword" } });
    const refused = await link(reference(ids.refused, "password"));
    expect(refused.status).toBe(403);
    expect(refused.body).toMatchObject({ error: "This 1Password item is never served.", details: { code: "access_denied" } });
    const listed = await board("GET", `/companies/${companyId}/secrets`);
    const refs = (listed.body as Array<{ externalRef: string | null }>).map((secret) => secret.externalRef);
    expect(refs).not.toContain(reference(ids.archived, "password"));
    expect(refs).not.toContain(reference(ids.refused, "password"));
  }, 180_000);

  it("lists the vault for import without refused or archived items, and per-vault health reads the vault", async () => {
    const preview = await board("POST", `/companies/${companyId}/secrets/remote-import/preview`, { providerConfigId, query: runTag, pageSize: 100 });
    expect(preview.status, codeOf(preview)).toBe(200);
    const candidates = preview.body.candidates as Array<{ externalRef: string; name: string; remoteName: string }>;
    // Only this run's listed Login item: not the refused one, not the archived one, and no item without a default field.
    expect(candidates.map((candidate) => candidate.externalRef)).toEqual([reference(ids.login, "password")]);
    // The title is shown to the board; the pointer's name is built from the ids.
    expect(candidates[0]).toMatchObject({ name: reference(ids.login, "password"), remoteName: `${runTag} listed` });
    expect(JSON.stringify(preview.body).includes(values.login), "the listing holds a value").toBe(false);
    // Importing links the row once, with one verifying read; a second import of it links nothing new.
    const imported = await board("POST", `/companies/${companyId}/secrets/remote-import`, {
      providerConfigId, secrets: [{ externalRef: reference(ids.login, "password") }],
    });
    expect(imported.status, codeOf(imported)).toBe(200);
    expect(imported.body).toMatchObject({ importedCount: 1, errorCount: 0 });
    const secretId = imported.body.results[0].secretId as string;
    const again = await board("POST", `/companies/${companyId}/secrets/remote-import`, {
      providerConfigId, secrets: [{ externalRef: reference(ids.login, "password") }],
    });
    expect(again.body).toMatchObject({ importedCount: 0, skippedCount: 1, errorCount: 0 });
    expect(again.body.results[0]).toMatchObject({ status: "skipped", conflicts: [{ type: "exact_reference", existingSecretId: secretId }] });

    const health = await board("POST", `/secret-provider-configs/${providerConfigId}/health`);
    expect(health.status).toBe(200);
    expect(health.body).toMatchObject({ status: "ready", details: { onePassword: { vaultMapped: true, vaultVisible: true, tokenPresent: true } } });
    expect(JSON.stringify(health.body).includes(token), "the health reply holds the token").toBe(false);
  }, 180_000);

  it("a blank field does not link, and a linked field that becomes blank fails the read", async () => {
    // The listed item's password links and reads while it has a value.
    const linked = await link(reference(ids.login, "password"));
    expect(linked.status, codeOf(linked)).toBe(201);
    expect((await bindToAgent([linked.body.id])).status).toBe(200);
    const before = await read(linked.body.key);
    expect(before.status, codeOf(before)).toBe(200);
    expect(sha256(before.body.value)).toBe(sha256(values.login));

    // Then, in 1Password, the password is emptied, and the item gets an empty field and one that holds only spaces.
    await sdkStep("blank fields of the listed item", async () => {
      const item = await client.items.get(vaultId, ids.login);
      await client.items.put({
        ...item,
        sections: [...item.sections, { id: "blanksection", title: "Blank section" }],
        fields: [
          ...item.fields.map((field) => (field.id === "password" ? { ...field, value: "" } : field)),
          { id: "empty", title: "empty", value: "", sectionId: "blanksection", fieldType: ItemFieldType.Concealed },
          { id: "spaces", title: "spaces", value: "   ", sectionId: "blanksection", fieldType: ItemFieldType.Concealed },
        ],
      });
    });
    const empty = await link(reference(ids.login, "empty", "blanksection"));
    const spaces = await link(reference(ids.login, "spaces", "blanksection"));
    const emptied = await read(linked.body.key);
    for (const reply of [empty, spaces, emptied]) {
      expect(reply.status, codeOf(reply)).toBeGreaterThanOrEqual(400);
      expect(BLANK_CODES).toContain(reply.body?.details?.code);
    }
    // Every code is one of the fixed safe codes by now.
    console.info(`[live] blank field codes: empty ${empty.body.details.code}, spaces ${spaces.body.details.code}, emptied ${emptied.body.details.code}`);
    const listed = await board("GET", `/companies/${companyId}/secrets`);
    const refs = (listed.body as Array<{ externalRef: string | null }>).map((secret) => secret.externalRef);
    expect(refs).not.toContain(reference(ids.login, "empty", "blanksection"));
    expect(refs).not.toContain(reference(ids.login, "spaces", "blanksection"));
    // The failed read is recorded as a failure, not as a success with an empty value.
    const events = await board("GET", `/secrets/${linked.body.id}/access-events`);
    const outcomes = (events.body as Array<{ outcome: string; errorCode: string | null }>).map((event) => event.outcome).sort();
    expect(outcomes).toEqual(["failure", "success"]);
  }, 180_000);

  it("a failure of the whole call is a safe code in the reply and the access record, and never shows the token", async () => {
    const linked = await link(reference(ids.plain, "credential"));
    expect((await bindToAgent([linked.body.id])).status).toBe(200);
    // A token 1Password refuses: well formed, for no account.
    const badToken = `ops_${Buffer.from(JSON.stringify({ signInAddress: "my.1password.com", email: "synthetic@example.invalid" })).toString("base64url")}`;
    process.env[TOKEN_ENV] = badToken;
    try {
      const reply = await read(linked.body.key);
      expect(SAFE_CODES).toContain(reply.body?.details?.code);
      expect(JSON.stringify(reply.body).includes(badToken), "the reply holds the token").toBe(false);
      // A code is printed only after it is checked to be one of the fixed safe codes.
      console.info(`[live] whole-call failure code: ${reply.body.details.code}`);
    } finally {
      process.env[TOKEN_ENV] = token;
    }
    const events = await board("GET", `/secrets/${linked.body.id}/access-events`);
    const failure = (events.body as Array<{ outcome: string; errorCode: string | null }>).find((event) => event.outcome === "failure");
    expect(SAFE_CODES).toContain(failure?.errorCode);
  }, 180_000);
});
