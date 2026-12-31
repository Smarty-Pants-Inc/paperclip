/**
 * A company for the read check's black-box files (`onepassword-read-check.integration.test.ts` and its live file): the
 * server's real routes and database, started by `startRunnerApiTestServer`, a signed-in administrator, a lead in a
 * running run, and reports whose runs say whether `DEPLOY_KEY` is set. Everything a case does goes through a route,
 * except the few rows each helper below says it writes, as the route would leave them.
 */
import { createHash, randomUUID } from "node:crypto";
import { join } from "node:path";
import {
  agents, companyMemberships, companySecretBindings, companySecretPolicyBindings, companySecrets, companySecretVersions, connectionGrants,
  heartbeatRuns, issues, principalPermissionGrants, toolApplications, toolCatalogEntries, toolConnections,
} from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect } from "vitest";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { ONEPASSWORD_TOOLS, onePasswordRisk } from "../../services/connectors/onepassword/catalog.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { descriptorHash, stableHash } from "../../services/tool-catalog-hash.js";
import { startRunnerApiTestServer } from "./runner-api-server.js";

export type ReadCheckServer = Awaited<ReturnType<typeof startRunnerApiTestServer>>;
export type Reply = { status: number; body: any };

const SAVED_ENV = [
  "PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "PAPERCLIP_API_URL",
  "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN", "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS", "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS",
] as const;
const VAULT = "v".repeat(26);
const ITEM = "i".repeat(26);
/** A reference by ids to one synthetic field. The read check decides access to it and never reads it. */
export const ref = (itemId = ITEM, fieldId = "credential") => `op://${VAULT}/${itemId}/${fieldId}`;
// An item the server never serves. The provider is ready only when this list is set.
const REFUSED_ITEM = "r".repeat(26);
// A run of a report prints only whether the variable is set, never a value.
export const REPORT_COMMAND = ["-e", "console.log('DEPLOY_KEY ' + (process.env.DEPLOY_KEY === undefined ? 'unset' : 'set'))"];
// The run statuses still on the execution path; every other status is an ended run.
const ACTIVE = new Set(["queued", "scheduled_retry", "running"]);

/** Waits for a state the server reaches by itself (a run that ends), reading it through a route, with one deadline. */
export async function until<T>(read: () => Promise<T | null | undefined>, what: string, ms = 90_000): Promise<T> {
  const deadline = Date.now() + ms;
  for (;;) {
    const value = await read();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

/**
 * Starts the server for one describe block, with `providerToken` as the 1Password provider's token, and puts every
 * setting it changes back afterwards.
 */
export function useReadCheckServer(providerToken: () => string) {
  const state = {} as { server: ReadCheckServer };
  const saved = new Map<string, string | undefined>();
  beforeAll(async () => {
    for (const name of SAVED_ENV) saved.set(name, process.env[name]);
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    // Each case signs in a new board member; the sign-in rate limit is for people, not these files.
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    // The provider's three settings: its token, the vault each company may use (readCheckCompany adds its company) and
    // the refused items.
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN = providerToken();
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS = "";
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS = REFUSED_ITEM;
    state.server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(state.server.root, "master.key");
    // A run of an agent the connection serves is given the server's own tools, which need its address.
    process.env.PAPERCLIP_API_URL = state.server.apiUrl;
  }, 120_000);
  afterAll(async () => {
    try { await state.server?.close(); }
    finally {
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });
  return state;
}

/**
 * A company whose agent secret binding policy is automatic, with its administrator signed in, and a lead in a running
 * run on a task: the fixture's agent. With `quiet`, a failed reply is reported by its status and code only, never its
 * text (for the live file, where text could come from 1Password).
 */
export async function readCheckCompany(server: ReadCheckServer, options: { quiet?: boolean } = {}) {
  // Nothing here needs a turn of the lead itself, whose own running run asks for each binding.
  const fixture = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
  const companyId = fixture.companyId;
  const userId = fixture.responsibleUserId!;
  await server.db.update(companyMemberships).set({ membershipRole: "admin" })
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
  await server.db.insert(principalPermissionGrants).values({
    companyId, principalType: "user", principalId: userId, permissionKey: "agents:configure", grantedByUserId: userId,
  });
  const cookie = await server.humanSession(userId);
  const send = async (headers: Record<string, string>, method: string, route: string, body?: unknown): Promise<Reply> => {
    const response = await fetch(`${server.apiUrl}/api${route}`, {
      method,
      headers: { ...headers, ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    let parsed: unknown = text;
    try { parsed = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, body: parsed };
  };
  const board = (method: string, route: string, body?: unknown) => send({ cookie, origin: server.apiUrl }, method, route, body);
  const describeReply = (reply: Reply) => options.quiet
    ? `status ${reply.status}, code ${typeof reply.body?.details?.code === "string" ? reply.body.details.code : "none"}`
    : JSON.stringify(reply.body);
  const ok = (reply: Reply, status = 200) => {
    expect(reply.status, describeReply(reply)).toBe(status);
    return reply.body;
  };
  const as = (agentId: string, runId: string) => {
    const token = createLocalAgentJwt(agentId, companyId, "process", runId);
    return (method: string, route: string, body?: unknown) =>
      send({ Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId }, method, route, body);
  };

  const policyRoute = `/companies/${companyId}/agent-secret-binding-policy`;
  const setPolicy = async (change: {
    mode?: "automatic" | "approval"; personApprovalSecretIds?: string[]; sort?: Array<{ secretId: string; as: "fine_for_agents" | "client_data" }>;
  }) => {
    const { revision } = ok(await board("GET", policyRoute));
    return ok(await board("PUT", policyRoute, { ...change, expectedRevision: revision }));
  };
  await setPolicy({ mode: "automatic" });

  // The operator maps the company to its vault; the administrator then makes the company's 1Password provider vault.
  process.env.PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS = [
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS, `${companyId}:${VAULT}`,
  ].filter(Boolean).join(",");
  const providerVault = ok(await board("POST", `/companies/${companyId}/secret-provider-configs`, {
    provider: "onepassword", displayName: "Fixture 1Password vault", status: "ready", config: { vaultId: VAULT },
  }), 201);

  const lead = { id: fixture.agentId, api: as(fixture.agentId, fixture.runId) };
  /** An agent written to the database as a hire leaves it: a report of the lead that runs a process. */
  const hire = async (name: string, reportsTo: string | null = lead.id) => (await server.db.insert(agents).values({
    companyId, name, role: "engineer", reportsTo, status: "idle", adapterType: "process",
    adapterConfig: { command: process.execPath, args: REPORT_COMMAND },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  }).returning())[0]!;

  const catalogEntryIds = async (connectionId: string) => (await server.db.select({ id: toolCatalogEntries.id }).from(toolCatalogEntries)
    .where(and(eq(toolCatalogEntries.companyId, companyId), eq(toolCatalogEntries.connectionId, connectionId)))).map((row) => row.id);
  /** Gives the connection, with all its actions on, to exactly these agents, through the finish route. */
  const giveConnection = async (connectionId: string, agentIds: string[]) =>
    ok(await board("POST", `/companies/${companyId}/tools/apps/${connectionId}/finish`, {
      enabledCatalogEntryIds: await catalogEntryIds(connectionId), askFirstCatalogEntryIds: [], access: { agentIds },
    }));

  /**
   * A 1Password connection, as its connect step leaves it once 1Password accepted the token (written to the database:
   * that step checks the token with 1Password first), then given to `agentIds` through the finish route. Its credential
   * is a company secret holding `token`, made and sorted as fine for agents through the secrets route.
   */
  const connect = async (token: string, agentIds: string[]) => {
    const credential = ok(await board("POST", `/companies/${companyId}/secrets`, {
      name: `1Password service account ${randomUUID().slice(0, 8)}`, provider: "local_encrypted", value: token, agentSort: "fine_for_agents",
    }), 201);
    // A second connection of the app joins the company's existing 1Password application, as connect does.
    const [existing] = await server.db.select().from(toolApplications)
      .where(and(eq(toolApplications.companyId, companyId), eq(toolApplications.name, "1Password")));
    const application = existing ?? (await server.db.insert(toolApplications).values({
      companyId, name: "1Password", type: "rest_api", status: "active", applicationKey: `app-gallery:1password:${randomUUID()}`,
      metadata: { galleryKey: "1password", sourceTemplateKey: "1password" },
    }).returning())[0]!;
    const config = {
      url: "https://my.1password.com/", methodConfig: {}, sourceTemplateKey: "1password", connectionMethodKey: "service-account",
      quarantineNewEntries: true,
    };
    const secretRefs = [{
      label: "Paste your 1Password Service Account token", required: true, secretId: credential.id as string,
      configPath: "credentials.authorization", versionSelector: "latest" as const,
    }];
    const [connection] = await server.db.insert(toolConnections).values({
      companyId, applicationId: application.id, name: existing ? `1Password ${randomUUID().slice(0, 4)}` : "1Password",
      uid: `${application.applicationKey}/${randomUUID()}`, transport: "rest_api", status: "draft", enabled: false, authKind: "api_key",
      config, transportConfig: config, credentialPolicy: "shared", credentialSource: "paperclip_vault", credentialSecretRefs: secretRefs,
      // As discovering its actions leaves it: the gateway offers no action of a connection that was never reached.
      healthStatus: "ok",
      credentialRefs: [{
        key: "Authorization", name: "credentials.authorization", prefix: "Bearer ", version: "latest", secretId: credential.id, placement: "header",
      }],
    }).returning();
    const [grant] = await server.db.insert(connectionGrants).values({
      companyId, connectionId: connection!.id, kind: "organization", isDefault: true, status: "active", credentialSecretRefs: secretRefs,
    }).returning({ id: connectionGrants.id });
    await server.db.insert(companySecretBindings).values({
      companyId, secretId: credential.id, targetType: "tool_connection", targetId: connection!.id, configPath: "credentials.authorization",
      versionSelector: "latest", required: true, label: secretRefs[0]!.label,
    });
    // The connector's own actions, as discovery stores them.
    await server.db.insert(toolCatalogEntries).values(ONEPASSWORD_TOOLS.map((tool) => {
      const risk = onePasswordRisk(tool.name);
      return {
        companyId, connectionId: connection!.id, applicationId: application.id, name: tool.name, title: tool.title, toolName: tool.name,
        description: tool.description, inputSchema: tool.inputSchema, annotations: tool.annotations, entryKind: "tool" as const,
        riskLevel: risk, status: "active" as const, versionHash: descriptorHash(tool, risk), schemaHash: stableHash(tool.inputSchema),
        isReadOnly: risk === "read", isWrite: risk !== "read", isDestructive: risk === "destructive",
      };
    }));
    await giveConnection(connection!.id, agentIds);
    return { connectionId: connection!.id, applicationId: application.id, grantId: grant!.id, credentialId: credential.id as string, give: (ids: string[]) => giveConnection(connection!.id, ids) };
  };

  /** A 1Password connection made through the connect route (which checks `token` with 1Password), then the finish route. */
  const connectThroughRoute = async (token: string, agentIds: string[]) => {
    const connected = ok(await board("POST", `/companies/${companyId}/tools/apps/connect`, {
      galleryKey: "1password", connectionMethodKey: "service-account", credentialValues: { "credentials.authorization": token },
    }), 201);
    await giveConnection(connected.connectionId, agentIds);
    return { connectionId: connected.connectionId as string, give: (ids: string[]) => giveConnection(connected.connectionId, ids) };
  };

  /** A tool policy made through the board's policy route. */
  const toolPolicy = async (body: Record<string, unknown>) =>
    ok(await board("POST", `/companies/${companyId}/tools/policies`, { priority: 1, ...body }), 201);

  /**
   * A pointer to one field, written to the database as linking leaves it under the company's provider vault: the link
   * route reads the field from 1Password first. Like every new company secret it starts unsorted; the administrator
   * then sorts it as fine for agents through the policy route, unless `unsorted`.
   */
  const pointer = async (reference = ref(), options: { unsorted?: boolean } = {}) => {
    const digest = createHash("sha256").update(reference).digest("hex").slice(0, 12);
    const [secret] = await server.db.insert(companySecrets).values({
      companyId, scope: "company", key: `op.fixture.${digest}`, name: reference, provider: "onepassword", providerConfigId: providerVault.id,
      status: "active", managedMode: "external_reference", externalRef: reference, latestVersion: 1,
    }).returning();
    const fingerprint = createHash("sha256").update(`onepassword:${reference}`).digest("hex");
    await server.db.insert(companySecretVersions).values({
      secretId: secret!.id, version: 1, status: "current", valueSha256: fingerprint, fingerprintSha256: fingerprint,
      material: { scheme: "onepassword_reference_v1", provider: "onepassword", reference },
    });
    if (!options.unsorted) await setPolicy({ sort: [{ secretId: secret!.id, as: "fine_for_agents" }] });
    return secret!;
  };

  /** An agent asks, in its run, for a binding of a secret onto itself or a report. */
  const ask = async (asker: { api: ReturnType<typeof as> }, secretId: string, targetAgentId: string, configPath = "env.DEPLOY_KEY") =>
    ok(await asker.api("POST", "/agents/me/secret-proposals", {
      kind: "binding", secretId, targetAgentId, configPath, justification: "Deploys need the key",
    }), 201);
  /** The request waits for a person, and there is a card to answer: a request with no card has no interaction id. */
  const isCard = (proposal: any) => proposal.status === "pending" && proposal.resolvedByPolicy === null && proposal.waitsFor === null
    && typeof proposal.interactionId === "string";
  const applied = (proposal: any) => proposal.status === "approved" && proposal.resolvedByPolicy === "automatic";

  /** Who the record says the policy bound, read from the database: no route shows it. */
  const records = () => server.db.select({
    agentId: companySecretPolicyBindings.agentId, configPath: companySecretPolicyBindings.configPath,
    secretId: companySecretPolicyBindings.secretId, proposalId: companySecretPolicyBindings.proposalId,
  }).from(companySecretPolicyBindings).where(eq(companySecretPolicyBindings.companyId, companyId))
    .orderBy(companySecretPolicyBindings.agentId, companySecretPolicyBindings.configPath);

  const project = async (name: string) => ok(await board("POST", `/companies/${companyId}/projects`, { name }), 201).id as string;

  /**
   * A task assigned to the agent through the issues route, by the administrator or by the run `from`, which wakes it;
   * returns that first run once it has ended, with its output. With `comment`, the administrator then comments on the
   * task, which wakes the agent for a second turn on it, returned as `second`. The task is then marked done through the
   * route, and no run of it is queued or at work any more when this returns.
   */
  const runOnTask = async (agentId: string, options: {
    from?: { api: ReturnType<typeof as> };
    projectId?: string;
    comment?: string;
    beforeComment?: () => Promise<void>;
  } = {}) => {
    const task = ok(await (options.from?.api ?? board)("POST", `/companies/${companyId}/issues`, {
      title: "Deploy the release", projectId: options.projectId ?? fixture.projectId, assigneeAgentId: agentId, status: "todo",
    }), 201);
    // Newest first: the assignment's own run is the last one listed.
    const runsOfTask = async () => ok(await board("GET", `/issues/${task.id}/runs`)) as Array<{ runId: string; status: string }>;
    // A run that ended before its process started, such as a follow-up withdrawn from the queue, has no log.
    const ended = async (runId: string) => {
      const run = ok(await board("GET", `/heartbeat-runs/${runId}`));
      const log = await board("GET", `/heartbeat-runs/${runId}/log`);
      return { run, output: log.status === 404 ? "" : String(ok(log).content ?? "") };
    };
    const first = await until(async () => {
      const run = (await runsOfTask()).at(-1);
      return run && !ACTIVE.has(run.status) ? ended(run.runId) : null;
    }, "the assigned task's run to end");
    let second: typeof first | undefined;
    if (options.comment) {
      await options.beforeComment?.();
      const comment = ok(await board("POST", `/issues/${task.id}/comments`, { body: options.comment }), 201);
      second = await until(async () => {
        for (const entry of await runsOfTask()) {
          if (entry.runId === first.run.id || ACTIVE.has(entry.status)) continue;
          const turn = await ended(entry.runId);
          if (JSON.stringify(turn.run.contextSnapshot).includes(comment.id)) return turn;
        }
        return null;
      }, "the run the comment woke to end");
    }
    ok(await board("PATCH", `/issues/${task.id}`, { status: "done" }));
    // Not a follow-up that is only scheduled for later: nothing in this fixture starts one, and its task is done.
    await until(async () => (await runsOfTask()).every((entry) => entry.status !== "queued" && entry.status !== "running"), "every run of the task to end");
    return { ...first, second, issueId: task.id as string };
  };

  /**
   * A running run of the agent on a new task in the project, written as the heartbeat leaves it, for on-demand reads.
   * The administrator asked for it. With `nobodyAsked` no one did, as for a scheduled heartbeat: the run still carries
   * a person, the company's default one, and its identity says that this is all they are to it.
   */
  const runningRun = async (agentId: string, projectId: string, options: { nobodyAsked?: { defaultUserId: string } } = {}) => {
    const [task] = await server.db.insert(issues).values({
      companyId, title: "Needs the key now", projectId, status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    const [run] = await server.db.insert(heartbeatRuns).values({
      companyId, agentId, issueId: task!.id, status: "running", responsibleUserId: options.nobodyAsked?.defaultUserId ?? userId,
      contextSnapshot: { issueId: task!.id, projectId },
    }).returning();
    if (options.nobodyAsked) {
      await initializeRunIdentity(server.db, {
        companyId, runId: run!.id, issueId: task!.id, responsibleUserId: options.nobodyAsked.defaultUserId, cause: "company_default",
      });
    }
    /** The run ends and its task is done, written as the heartbeat and the agent's last call leave them. */
    const end = async () => {
      const at = new Date();
      await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at, updatedAt: at }).where(eq(heartbeatRuns.id, run!.id));
      await server.db.update(issues).set({ status: "done", completedAt: at, updatedAt: at }).where(eq(issues.id, task!.id));
    };
    return { runId: run!.id, api: as(agentId, run!.id), end };
  };

  /** An on-demand read of the secret by its key, in the run. */
  const read = async (run: { api: ReturnType<typeof as> }, key: string) => {
    const reply = await run.api("POST", `/agents/me/secrets/${encodeURIComponent(key)}/value`);
    return { status: reply.status, code: reply.body?.details?.code };
  };

  /** The same field asked of the 1Password connection itself, in the same run, through the tool gateway's routes; null when it offers no such action. */
  const readThroughConnection = async (run: { api: ReturnType<typeof as> }, reference: string) => {
    const session = await run.api("POST", "/tool-gateway/sessions", {});
    if (session.status !== 201) return { status: session.status, code: session.body?.code ?? session.body?.details?.code };
    const gateway = { "x-paperclip-tool-gateway-token": session.body.token as string };
    const listed = ok(await send(gateway, "GET", "/tool-gateway/tools"));
    const tool = ((Array.isArray(listed) ? listed : listed.tools) as Array<{ name: string }>).find((entry) => /resolve-secret/.test(entry.name));
    if (!tool) return null;
    const reply = await send(gateway, "POST", "/tool-gateway/tools/call", { tool: tool.name, parameters: { reference } });
    return { status: reply.status, code: reply.body?.reasonCode };
  };

  const accessEvents = async (secretId: string) => ok(await board("GET", `/secrets/${secretId}/access-events`)) as Array<Record<string, unknown>>;
  /** The request as the administrator's list of requests shows it now. */
  const proposal = async (proposalId: string) => {
    const listed = ok(await board("GET", `/companies/${companyId}/secret-proposals?limit=200`));
    return ((Array.isArray(listed) ? listed : listed.proposals) as any[]).find((entry) => entry.id === proposalId);
  };
  const agentEnv = async (agentId: string) => (ok(await board("GET", `/agents/${agentId}`)).adapterConfig?.env ?? {}) as Record<string, unknown>;

  return {
    ...fixture, companyId, board, ok, lead, hire, connect, connectThroughRoute, toolPolicy, pointer, ask, isCard, applied, records, project,
    runOnTask, runningRun, read, readThroughConnection, accessEvents, proposal, agentEnv, setPolicy,
  };
}

/** The run started without the variable, said so in its wake, and kept going. */
export function expectWithheld(started: { run: any; output: string }, code: string) {
  expect(started.run.status, `run ${started.run.status}`).toBe("succeeded");
  expect(started.output).toContain("DEPLOY_KEY unset");
  expect(started.output).not.toContain("DEPLOY_KEY set");
  expect(started.run.contextSnapshot.paperclipSecrets.withheld).toEqual([
    expect.objectContaining({ envKey: "DEPLOY_KEY", configPath: "env.DEPLOY_KEY", code }),
  ]);
  const notice = String(started.run.contextSnapshot.paperclipWake?.connectionInstructions?.text);
  expect(notice).toContain("## Secrets left out of this run");
  expect(notice).toContain(`\`DEPLOY_KEY\`: binding withheld in this run (${code}).`);
}
