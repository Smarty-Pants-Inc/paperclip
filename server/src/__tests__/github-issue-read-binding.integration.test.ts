import { randomBytes, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  companySecretBindings,
  connectionGrants,
  createDb,
  secretAccessEvents,
  toolApplications,
  toolCallEvents,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolInvocations,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
} from "@paperclipai/db";
import { secretService } from "../services/secrets.js";
import { createToolGatewayService, shortStableId } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { githubCredentialsFixture } from "./helpers/github-credentials-fixture.js";

// test-budget:allow-standalone-db: Run the fork regression on both revisions without changing the upstream suite.
const postgresOptions = { localOnly: true };
const support = await getEmbeddedPostgresTestSupport(postgresOptions);
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

describeEmbeddedPostgres("GitHub issue read bindings", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    database = await startEmbeddedPostgresTestDatabase("paperclip-github-issue-read-binding-", postgresOptions);
    db = createDb(database.connectionString);
  }, 90_000);

  afterAll(async () => {
    try {
      await db?.$client.end({ timeout: 1 });
    } finally {
      vi.unstubAllEnvs();
      await database?.cleanup();
    }
  });

  it("keeps only operator-bound GitHub issue reads on the shared App connection", async () => {
    const { companyId, agentId, runId, issueId } = await githubCredentialsFixture(() => db).seed();
    const owner = "acme";
    const boundRepo = "example";
    const otherRepo = "another-example";
    const unlistedRepo = "unlisted-example";
    const [application] = await db.insert(toolApplications).values({
      companyId, applicationKey: "github", name: "GitHub fixture", type: "mcp_http", status: "active",
    }).returning({ id: toolApplications.id });

    async function installIssueRead(name: string, connectionConfig: Record<string, unknown>, secretId?: string) {
      const config = {
        // If dispatch regresses, the gateway rejects link-local endpoints without DNS or a socket.
        url: "https://[fe80::1]/mcp",
        sourceTemplateKey: "github",
        ...connectionConfig,
      };
      const ref = secretId ? { secretId, configPath: "oauth.access_token", versionSelector: "latest" as const } : undefined;
      const credentialSecretRefs = ref ? [ref] : [];
      const [connection] = await db.insert(toolConnections).values({
        companyId, applicationId: application!.id, name, uid: `test/${randomUUID()}`,
        transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok",
        config, transportConfig: config, credentialSecretRefs,
        credentialPolicy: ref ? "per_agent" : "shared",
        authKind: ref ? "oauth" : "none",
      }).returning({ id: toolConnections.id });
      const connectionId = connection!.id;
      await db.insert(connectionGrants).values({
        companyId, connectionId, credentialSecretRefs, status: "active",
        kind: ref ? "agent" : "organization", subjectAgentId: ref ? agentId : null, isDefault: !ref,
      });
      if (ref) {
        await db.insert(companySecretBindings).values({
          companyId, ...ref, targetType: "tool_connection", targetId: connectionId, required: true,
        });
      }
      await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
      const [catalogEntry] = await db.insert(toolCatalogEntries).values({
        companyId, applicationId: application!.id, connectionId, name: "issue_read", toolName: "issue_read",
        inputSchema: {
          type: "object",
          properties: {
            owner: { type: "string" }, repo: { type: "string" }, issue_number: { type: "integer" },
            method: { type: "string", enum: ["get", "get_comments"] },
          },
          required: ["owner", "repo", "issue_number", "method"],
          additionalProperties: false,
        },
        annotations: { readOnlyHint: false }, riskLevel: "read", isReadOnly: true, versionHash: randomUUID(),
      }).returning({ id: toolCatalogEntries.id });
      return { connectionId, catalogEntryId: catalogEntry!.id, alias: `mcp.github-${shortStableId(connectionId)}:issue-read` };
    }

    // No private key: the real resolver must fail before contacting GitHub.
    const shared = await installIssueRead("Shared App", {
      connectionMethodKey: "app-installation",
      methodConfig: {
        appId: "1",
        installationId: "1",
        repositories: `${owner}/${boundRepo}, ${owner}/${otherRepo}`,
        permissionProfile: "read",
      },
    });
    const token = await secretService(db).create(companyId, {
      name: "Dedicated GitHub fixture token",
      key: "dedicated_github_fixture_token",
      provider: "local_encrypted",
      value: "synthetic-dedicated-credential",
    });
    const dedicated = await installIssueRead("Dedicated GitHub", { connectionMethodKey: "managed" }, token.id);

    const [profile] = await db.insert(toolProfiles).values({
      companyId, profileKey: "github-issue-read", name: "GitHub issue read", defaultAction: "deny",
    }).returning({ id: toolProfiles.id });
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });
    await db.insert(toolProfileEntries).values({
      companyId, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName: shared.alias,
    });

    const envKey = "PAPERCLIP_GITHUB_ISSUE_READ_BINDINGS";
    const originalBindings = process.env[envKey];
    const gatewayFor = (repositories: string[]) => {
      try {
        if (repositories.length === 0) delete process.env[envKey];
        else process.env[envKey] = JSON.stringify(repositories.map(repo => ({
          companyId, agentId, connectionId: shared.connectionId, repository: `${owner}/${repo}`,
        })));
        return createToolGatewayService(db, { toolActionSigningSecret: "test-tool-action-signing-secret" });
      } finally {
        if (originalBindings === undefined) delete process.env[envKey];
        else process.env[envKey] = originalBindings;
      }
    };
    const unboundGateway = gatewayFor([]);
    const boundGateway = gatewayFor([boundRepo, unlistedRepo]);
    const session = await boundGateway.createSession({ companyId, agentId, runId, issueId });
    const issueRead = (gateway: ReturnType<typeof gatewayFor>, idempotencyKey: string, repo: string, method: string) =>
      gateway.executeTool({ sessionToken: session.token, tool: shared.alias, idempotencyKey,
        parameters: { owner, repo, issue_number: 1, method } });
    const invocationFor = async (idempotencyKey: string) => {
      const [invocation] = await db.select().from(toolInvocations).where(and(
        eq(toolInvocations.companyId, companyId), eq(toolInvocations.idempotencyKey, idempotencyKey),
      ));
      return invocation;
    };
    const dedicatedVaultReads = () => db.select().from(secretAccessEvents).where(and(
      eq(secretAccessEvents.companyId, companyId), eq(secretAccessEvents.secretId, token.id),
    ));

    for (const [repo, message] of [
      [boundRepo, "The GitHub App private key is unavailable"],
      [unlistedRepo, "The requested repository is not in the GitHub App repository selection"],
    ] as const) {
      await expect(issueRead(boundGateway, repo, repo, "get")).rejects.toMatchObject({ status: 422, message });
      const invocation = await invocationFor(repo);
      expect(invocation).toMatchObject({
        connectionId: shared.connectionId, catalogEntryId: shared.catalogEntryId, toolName: shared.alias,
        policyDecision: "allow", status: "failed", errorMessage: message,
      });
      const [failure] = await db.select().from(toolCallEvents).where(and(
        eq(toolCallEvents.invocationId, invocation!.id), eq(toolCallEvents.eventType, "call_failed"),
      ));
      expect(failure).toMatchObject({ outcome: "failure", connectionId: shared.connectionId });
      expect(failure!.metadata ?? {}).not.toHaveProperty("execution");
    }
    expect(await dedicatedVaultReads()).toHaveLength(0);

    for (const [gateway, key, repo, method] of [
      [unboundGateway, "absent-binding", boundRepo, "get"],
      [boundGateway, "different-repo", otherRepo, "get"],
      [boundGateway, "different-method", boundRepo, "get_comments"],
    ] as const) {
      await expect(issueRead(gateway, key, repo, method), key).rejects.toMatchObject({ status: 403, reasonCode: "deny_default" });
      expect(await invocationFor(key), key).toMatchObject({
        connectionId: dedicated.connectionId, catalogEntryId: dedicated.catalogEntryId,
        toolName: dedicated.alias, policyDecision: "deny", status: "denied", errorCode: "deny_default",
      });
    }
    expect(await dedicatedVaultReads()).toContainEqual(expect.objectContaining({
      consumerType: "tool_connection", consumerId: dedicated.connectionId, configPath: "oauth.access_token", outcome: "success",
    }));
  });
});
