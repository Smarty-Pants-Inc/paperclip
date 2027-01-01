// Fork: an agent may put a company secret into another agent's settings, a project, a routine or a tool connection only
// if its own agent holds the secret. A binding a person made or approved counts. A binding the company's policy made
// with no person counts while the agent gets the value through it. The same rows are played for all four places.
//
// The server's real routes and database, and the agent's own run token (helpers/onepassword-read-check-company.ts, which
// says what it writes to the database itself). Made-up values only; nothing here calls 1Password.
import { randomUUID } from "node:crypto";
import { agents, companyMemberships, companySecretBindings, principalPermissionGrants } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { initializeRunIdentity } from "../services/run-identity.js";
import { REPORT_COMMAND, readCheckCompany, useReadCheckServer, type Reply } from "./helpers/onepassword-read-check-company.js";

// Not a 1Password token: a fixture string that no account accepts.
const PROVIDER_TOKEN = "integration-fixture-provider-token";
const PLACES = ["another agent's settings", "a project", "a routine", "a tool connection"] as const;
type Place = (typeof PLACES)[number];

describe("a secret an agent puts somewhere else", () => {
  const state = useReadCheckServer(() => PROVIDER_TOKEN);
  const ref = (secretId: string) => ({ type: "secret_ref" as const, secretId, version: "latest" as const });

  /** A company with a worker who may change projects, routines, agents and connections, and a lead who asks for it. */
  async function company() {
    const f = await readCheckCompany(state.server);
    const worker = await f.hire("Worker");
    // An agent that takes a provider key: an agent may not configure one that runs a command on the server.
    const [other] = await state.server.db.insert(agents).values({
      companyId: f.companyId, name: "Other", role: "engineer", reportsTo: worker.id, status: "idle", adapterType: "claude_local", adapterConfig: {},
    }).returning();
    await state.server.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "agent", principalId: worker.id, status: "active", membershipRole: "member",
    });
    for (const permissionKey of ["projects:write", "tasks:assign", "agents:configure", "tools:manage_connections"]) {
      await state.server.db.insert(principalPermissionGrants).values({
        companyId: f.companyId, principalType: "agent", principalId: worker.id, permissionKey,
      });
    }
    const secret = async () => f.ok(await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: `Deploy setting ${randomUUID().slice(0, 8)}`, provider: "local_encrypted", value: "fixture-only", agentSort: "fine_for_agents",
    }), 201) as { id: string; key: string };
    /** The policy gives the worker the secret with no person. */
    const givenByPolicy = async (secretId: string, configPath = "env.DEPLOY_KEY") =>
      expect(f.applied(await f.ask(f.lead, secretId, worker.id, configPath))).toBe(true);
    const needsPerson = (...secretIds: string[]) => f.setPolicy({ personApprovalSecretIds: secretIds });
    /** A run of the worker that the administrator asked for. */
    const workerRun = async (projectId = f.projectId) => {
      const run = await f.runningRun(worker.id, projectId);
      await initializeRunIdentity(state.server.db, {
        companyId: f.companyId, runId: run.runId, responsibleUserId: f.responsibleUserId, cause: "instruction",
      });
      return run;
    };
    /** The worker, in a run of its own, puts the secret into the place. */
    const put = async (place: Place, secretId: string, fromProjectId?: string): Promise<Reply> => {
      const { api } = await workerRun(fromProjectId);
      const env = { PLACED_KEY: ref(secretId) };
      if (place === "another agent's settings") {
        return api("PATCH", `/agents/${other!.id}`, { adapterConfig: { env: { ANTHROPIC_API_KEY: ref(secretId) } } });
      }
      if (place === "a project") return api("PATCH", `/projects/${f.projectId}`, { env });
      if (place === "a routine") {
        return api("POST", `/companies/${f.companyId}/routines`, {
          projectId: f.projectId, title: "Nightly deploy", assigneeAgentId: worker.id, status: "paused", env,
        });
      }
      return api("POST", `/companies/${f.companyId}/tools/connections`, {
        name: `Deploy service ${randomUUID().slice(0, 8)}`, transport: "mcp_remote", authKind: "api_key", status: "draft", enabled: false,
        transportConfig: { url: "https://1.1.1.1/mcp" },
        credentialRefs: [{
          key: "Authorization", name: "credentials.authorization", prefix: "Bearer ", version: "latest", secretId, placement: "header",
        }],
        credentialSecretRefs: [{ secretId, configPath: "credentials.authorization", versionSelector: "latest", required: true, label: "Token" }],
      });
    };
    /** Changes something else there and leaves the secret as it is. */
    const editBeside = async (place: Place, saved: any): Promise<Reply> => {
      const { api } = await workerRun();
      const env = { PLACED_KEY: ref(saved.secretId), PLAIN: "1" };
      if (place === "another agent's settings") return api("PATCH", `/agents/${other!.id}`, { adapterConfig: { model: "claude-sonnet-4-5" } });
      if (place === "a project") return api("PATCH", `/projects/${f.projectId}`, { env });
      if (place === "a routine") return api("PATCH", `/routines/${saved.id}`, { env });
      return api("PATCH", `/tool-connections/${saved.id}`, { name: "Deploy service, renamed" });
    };
    /** Where the secret is bound beside the worker itself. */
    const elsewhere = async (secretId: string) => (await state.server.db.select({ type: companySecretBindings.targetType, id: companySecretBindings.targetId })
      .from(companySecretBindings).where(and(eq(companySecretBindings.companyId, f.companyId), eq(companySecretBindings.secretId, secretId))))
      .filter((row) => row.id !== worker.id).map((row) => row.type);
    const allowed = async (place: Place, secretId: string) => {
      const reply = await put(place, secretId);
      expect([200, 201], JSON.stringify(reply.body)).toContain(reply.status);
      expect(await elsewhere(secretId)).toHaveLength(1);
      return { ...reply.body, secretId };
    };
    const refused = async (place: Place, secretId: string, fromProjectId?: string) => {
      const reply = await put(place, secretId, fromProjectId);
      expect(reply.status, JSON.stringify(reply.body)).toBe(403);
      expect(String(reply.body.error)).toMatch(place === "a tool connection" ? /ungranted company secrets/ : /only a secret that it already holds itself \(env\.(PLACED_KEY|ANTHROPIC_API_KEY)\)/);
      expect(await elsewhere(secretId)).toEqual([]);
    };
    return { ...f, worker, secret, givenByPolicy, needsPerson, allowed, refused, editBeside, elsewhere };
  }

  describe.each(PLACES)("%s", (place) => {
    it("takes a secret the policy gave the agent, which gets its value", async () => {
      const f = await company();
      const secret = await f.secret();
      await f.givenByPolicy(secret.id);
      await f.allowed(place, secret.id);
    }, 120_000);

    it("refuses a secret the policy gave the agent once an administrator marks it as needing a person, and takes it when the mark is gone", async () => {
      const f = await company();
      const secret = await f.secret();
      await f.givenByPolicy(secret.id);
      await f.needsPerson(secret.id);
      await f.refused(place, secret.id);
      await f.needsPerson();
      await f.allowed(place, secret.id);
    }, 120_000);

    it("refuses a 1Password pointer the policy gave the agent while the connection does not give it the field, and takes it when it does", async () => {
      const f = await company();
      const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, f.worker.id]);
      const secret = await f.pointer();
      await f.givenByPolicy(secret.id);
      await connection.give([f.lead.id]);
      await f.refused(place, secret.id);
      await connection.give([f.lead.id, f.worker.id]);
      await f.allowed(place, secret.id);
    }, 120_000);

    it("refuses a 1Password pointer in a run whose project the connection is blocked for, and takes it in another run of the agent", async () => {
      const f = await company();
      await f.connect(PROVIDER_TOKEN, [f.lead.id, f.worker.id]);
      const mail = await f.project("Mail");
      await f.toolPolicy({ name: "Mail tasks never read the vault", policyType: "block", selectors: { projectId: mail } });
      const secret = await f.pointer();
      await f.givenByPolicy(secret.id);
      await f.refused(place, secret.id, mail);
      await f.allowed(place, secret.id);
    }, 120_000);

    it("refuses a 1Password pointer that the agent gets only in runs for one person, since other runs would get it there", async () => {
      const f = await company();
      const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, f.worker.id]);
      const secret = await f.pointer();
      await f.givenByPolicy(secret.id);
      f.ok(await f.board("PUT", `/tool-connections/${connection.connectionId}/grants/${connection.grantId}/members`, { memberUserIds: [f.responsibleUserId] }));
      await f.refused(place, secret.id);
    }, 120_000);

    it("takes a marked secret when a person approved it for the agent", async () => {
      const f = await company();
      const secret = await f.secret();
      await f.needsPerson(secret.id);
      const card = await f.ask(f.lead, secret.id, f.worker.id);
      expect(f.isCard(card)).toBe(true);
      f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));
      await f.allowed(place, secret.id);
    }, 120_000);

    it("takes a marked secret that the agent has from a person as well as from the policy", async () => {
      const f = await company();
      const secret = await f.secret();
      f.ok(await f.board("PATCH", `/agents/${f.worker.id}`, {
        adapterConfig: { command: process.execPath, args: REPORT_COMMAND, env: { OWN_KEY: ref(secret.id) } },
      }));
      await f.givenByPolicy(secret.id, "access.DEPLOY");
      await f.needsPerson(secret.id);
      await f.allowed(place, secret.id);
    }, 120_000);

    it("keeps a secret it already had when the agent changes something beside it, also once the secret is marked", async () => {
      const f = await company();
      const secret = await f.secret();
      await f.givenByPolicy(secret.id);
      const saved = await f.allowed(place, secret.id);
      await f.needsPerson(secret.id);
      const reply = await f.editBeside(place, saved);
      expect(reply.status, JSON.stringify(reply.body)).toBe(200);
      expect(await f.elsewhere(secret.id)).toHaveLength(1);
    }, 120_000);

    it("refuses a secret the agent does not have at all", async () => {
      const f = await company();
      const secret = await f.secret();
      await f.refused(place, secret.id);
    }, 120_000);
  });
});
