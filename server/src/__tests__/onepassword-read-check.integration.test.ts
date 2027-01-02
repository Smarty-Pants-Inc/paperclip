/**
 * The read check for 1Password pointers, through the server's real HTTP routes, a real database and real runs, for
 * everything that needs no call to 1Password: what the agent secret binding policy does with a binding of a pointer,
 * what it records, what a run starts with when the connection withholds the field, an on-demand read, and the migration
 * that fills the record. Nothing is replaced.
 *
 * Some fixture state is written to the database rather than through a route
 * (`helpers/onepassword-read-check-company.ts`):
 * - The 1Password connection's connect step. That route checks the token with 1Password before it saves anything, and
 *   the provider's token here is a fixture string no account accepts. Its rows are the ones connect writes after that
 *   check; access is then set through the real finish route. The live file
 *   (`onepassword-read-check.live.integration.test.ts`) makes the connection through the connect route with a real account.
 * - A pointer, as linking leaves it: the link route reads the field from 1Password first. Its provider vault is made
 *   through the real route, and the administrator sorts it through the policy route.
 * - Agents, runs, whom a run is for, other members and the outdated catalog entry.
 *
 * The read check itself never calls 1Password, and a value it withholds is withheld before the provider is asked. A
 * read it lets through goes on to the provider's worker, where the SDK refuses the fixture token before any network
 * request; the provider then answers `access_denied`, which only a read that passed the check can get.
 */
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path, { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { authUsers, companyMemberships, toolCatalogEntries } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, describe, expect, it } from "vitest";
import { REPORT_COMMAND, expectWithheld, readCheckCompany, ref, until, useReadCheckServer, type Reply } from "./helpers/onepassword-read-check-company.js";
import { freePort, startServerProcess } from "./helpers/private-work-switch.js";

// Not 1Password tokens: fixture strings, so nothing in this file could read a vault.
const PROVIDER_TOKEN = "integration-fixture-provider-token";
const OTHER_TOKEN = "integration-fixture-other-account-token";
// What the provider answers a read that passed the check: the SDK refused the fixture token.
const REACHED_THE_PROVIDER = { status: 403, code: "access_denied" };
// What the connection answers a call the gateway let through: its own client refused the fixture token, with no request.
const REACHED_THE_CONNECTOR = { status: 422, code: undefined };
const WITHHELD = { status: 403, code: "connection_withholds" };
const WITHHELD_REASON = "The 1Password connection does not give this field to this agent here, so the value is withheld.";

describe("the read check for 1Password pointers through the real routes", () => {
  const state = useReadCheckServer(() => PROVIDER_TOKEN);

  it("binds a pointer with no card when the asking lead and the receiving report may both read the field, and records who made it", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    const proposal = await f.ask(f.lead, secret.id, report.id);
    expect(f.applied(proposal)).toBe(true);
    expect(await f.records()).toEqual([{ agentId: report.id, configPath: "env.DEPLOY_KEY", secretId: secret.id, proposalId: proposal.id }]);
    expect(await f.agentEnv(report.id)).toMatchObject({ DEPLOY_KEY: { type: "secret_ref", secretId: secret.id } });
  }, 120_000);

  it("gives a person's card for a pointer no administrator has sorted, though the connection gives both agents the field", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer(ref(), { unsorted: true });
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expect(await f.agentEnv(report.id)).toEqual({});
    expect(await f.records()).toEqual([]);
    // Sorting allows a new request at another path; it does not approve the original card.
    await f.setPolicy({ sort: [{ secretId: secret.id, as: "fine_for_agents" }] });
    const proposal = await f.ask(f.lead, secret.id, report.id, "env.OTHER_KEY");
    expect(f.applied(proposal)).toBe(true);
    expect(await f.records()).toEqual([{ agentId: report.id, configPath: "env.OTHER_KEY", secretId: secret.id, proposalId: proposal.id }]);
  }, 120_000);

  it("checks the shared account audience for a request, a target with no run and each delivery", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    const limitTo = async (userId: string) => f.ok(await f.board("PUT",
      `/tool-connections/${connection.connectionId}/grants/${connection.grantId}/members`, { memberUserIds: [userId] }));
    // The lead's run has the named member; the receiving report has no run at request time.
    await limitTo(f.responsibleUserId!);
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id, "env.OTHER_KEY"))).toBe(true);
    const run = await f.runningRun(report.id, f.projectId);
    const read = async () => {
      const reply = await run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
      return { status: reply.status, code: reply.body?.details?.code };
    };
    expect(await read()).toEqual(REACHED_THE_PROVIDER);
    const other = randomUUID();
    await state.server.db.insert(authUsers).values({
      id: other, name: "Other member", email: `${other}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await state.server.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "user", principalId: other, status: "active", membershipRole: "member",
    });
    await limitTo(other);
    expect(await read()).toEqual({ status: 403, code: "connection_withholds" });
    await run.end();
    expectWithheld(await f.runOnTask(report.id), "connection_withholds");
  }, 180_000);

  it("counts nobody in a run that nobody asked for, and in a task such a run hands on, as the connection does", async () => {
    const f = await readCheckCompany(state.server);
    const planner = await f.hire("Planner");
    const worker = await f.hire("Worker", planner.id);
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, planner.id, worker.id]);
    const secret = await f.pointer();
    for (const agent of [planner, worker]) expect(f.applied(await f.ask(f.lead, secret.id, agent.id))).toBe(true);
    // The shared account is limited to one person, who is also the company's default person.
    const person = f.responsibleUserId!;
    f.ok(await f.board("PATCH", `/companies/${f.companyId}`, { defaultResponsibleUserId: person }));
    f.ok(await f.board("PUT", `/tool-connections/${connection.connectionId}/grants/${connection.grantId}/members`, { memberUserIds: [person] }));
    // In a run that person asked for, the connection and the binding both say yes.
    const asked = await f.runningRun(planner.id, f.projectId);
    expect(await f.readThroughConnection(asked, secret.externalRef!)).toEqual(REACHED_THE_CONNECTOR);
    expect(await f.read(asked, secret.key)).toEqual(REACHED_THE_PROVIDER);
    await asked.end();
    // In a run that only carries them, both say no, and a request made in it waits for a person.
    const unasked = await f.runningRun(planner.id, f.projectId, { nobodyAsked: { defaultUserId: person } });
    expect(await f.readThroughConnection(unasked, secret.externalRef!)).toEqual({ status: 403, code: "grant_audience_denied" });
    expect(await f.read(unasked, secret.key)).toEqual(WITHHELD);
    // (The fixture's run has not checked out its task, so this request is in the administrator's list and has no card.)
    expect(await f.ask(unasked, secret.id, planner.id, "env.OTHER_KEY")).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    // The worker's own run, on the task it is handed there, starts without the variable.
    expectWithheld(await f.runOnTask(worker.id, { from: unasked }), "connection_withholds");
    await unasked.end();
  }, 180_000);

  it("withholds in a run whose default person may no longer act in the company, as the connection does, though the account is open", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    // The shared account is open to every member.
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    const defaultUserId = randomUUID();
    await state.server.db.insert(authUsers).values({
      id: defaultUserId, name: "Default person", email: `${defaultUserId}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    const [membership] = await state.server.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "user", principalId: defaultUserId, status: "active", membershipRole: "member",
    }).returning();
    const now = async (change: Partial<typeof companyMemberships.$inferInsert>) => {
      await state.server.db.update(companyMemberships).set(change).where(eq(companyMemberships.id, membership!.id));
      const run = await f.runningRun(report.id, f.projectId, { nobodyAsked: { defaultUserId } });
      const answers = { connection: await f.readThroughConnection(run, secret.externalRef!), binding: await f.read(run, secret.key) };
      await run.end();
      return answers;
    };
    expect(await now({ status: "active" })).toEqual({ connection: REACHED_THE_CONNECTOR, binding: REACHED_THE_PROVIDER });
    expect(await now({ status: "suspended" })).toEqual({ connection: { status: 403, code: "RESPONSIBLE_USER_UNAVAILABLE" }, binding: WITHHELD });
    expect(await now({ status: "active", membershipRole: "viewer" }))
      .toEqual({ connection: { status: 403, code: "RESPONSIBLE_USER_UNAUTHORIZED" }, binding: WITHHELD });
  }, 180_000);

  it("checks a new mark on a local secret before reusing the same task's prepared turn", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const secret = f.ok(await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: "Local deploy setting", provider: "local_encrypted", value: "fixture-only", agentSort: "fine_for_agents",
    }), 201);
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    const turns = await f.runOnTask(report.id, {
      comment: "Please deploy again.",
      beforeComment: async () => { await f.setPolicy({ personApprovalSecretIds: [secret.id] }); },
    });
    expect(turns.output).toContain("DEPLOY_KEY set");
    expectWithheld(turns.second!, "secret_marked_for_person");
    const events = (await f.accessEvents(secret.id)).filter((event) => event.heartbeatRunId === turns.second!.run.id);
    expect(events.map((event) => event.errorCode)).toEqual(["secret_marked_for_person"]);
  }, 180_000);

  it("rejects a refused item before making a card, by id or source path, even in approval mode", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const item = "a".repeat(26);
    const secret = await f.pointer(ref(item));
    const unsorted = await f.pointer(ref(item, "other"), { unsorted: true });
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    await connection.give([f.lead.id]);
    const run = await f.runningRun(report.id, f.projectId);
    const previous = process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS!;
    try {
      process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS = `${previous},${item}`;
      const request = { kind: "binding", targetAgentId: report.id, configPath: "env.OTHER_KEY", justification: "Deploy setting" };
      const route = "/agents/me/secret-proposals";
      const byId = (secretId: string) => f.lead.api("POST", route, { ...request, secretId });
      const unsortedReply = await byId(unsorted.id);
      const unservedReply = await byId(secret.id);
      await f.setPolicy({ mode: "approval" });
      const bySource = await run.api("POST", route, { ...request, sourceConfigPath: "env.DEPLOY_KEY" });
      for (const reply of [unsortedReply, unservedReply, bySource]) {
        expect(reply.status).toBe(403);
        expect(reply.body.details).toMatchObject({ code: "access_denied", provider: "onepassword" });
        expect(reply.body).not.toHaveProperty("interactionId");
      }
      const proposals = f.ok(await f.board("GET", `/companies/${f.companyId}/secret-proposals`));
      expect(Array.isArray(proposals) ? proposals : proposals.proposals).toHaveLength(1);
      expect(await f.agentEnv(report.id)).not.toHaveProperty("OTHER_KEY");
    } finally {
      process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS = previous;
      await run.end();
    }
  }, 120_000);

  it("uses a person's approved path for an on-demand read even with a policy-made access alias", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id, "access.DEPLOY"))).toBe(true);
    await connection.give([f.lead.id]);
    const card = await f.ask(f.lead, secret.id, report.id);
    expect(f.isCard(card)).toBe(true);
    f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));
    const run = await f.runningRun(report.id, f.projectId);
    const read = await run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
    expect({ status: read.status, code: read.body?.details?.code }).toEqual(REACHED_THE_PROVIDER);
    expect(await f.accessEvents(secret.id)).toContainEqual(expect.objectContaining({ configPath: "env.DEPLOY_KEY", heartbeatRunId: run.runId }));
  }, 120_000);

  it("reads the policy's path rather than a person's older one, which it reads only once the policy's is withheld", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const secret = f.ok(await f.board("POST", `/companies/${f.companyId}/secrets`, {
      name: "Local deploy setting", provider: "local_encrypted", value: "fixture-first", agentSort: "fine_for_agents",
    }), 201);
    // A person pins version 1 to a variable by hand; the policy then gives the same agent an alias at latest.
    f.ok(await f.board("PATCH", `/agents/${report.id}`, { adapterConfig: {
      command: process.execPath, args: REPORT_COMMAND, env: { PINNED_KEY: { type: "secret_ref", secretId: secret.id, version: 1 } },
    } }));
    expect(f.applied(await f.ask(f.lead, secret.id, report.id, "access.DEPLOY"))).toBe(true);
    f.ok(await f.board("POST", `/secrets/${secret.id}/rotate`, { value: "fixture-second" }));
    const run = await f.runningRun(report.id, f.projectId);
    const value = async () => f.ok(await run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`));
    expect(await value()).toMatchObject({ version: 2, value: "fixture-second" });
    await f.setPolicy({ personApprovalSecretIds: [secret.id] });
    expect(await value()).toMatchObject({ version: 1, value: "fixture-first" });
    const events = (await f.accessEvents(secret.id)).filter((event) => event.heartbeatRunId === run.runId);
    expect(events.map((event) => [event.configPath, event.errorCode]).sort()).toEqual([
      ["access.DEPLOY", null], ["access.DEPLOY", "secret_marked_for_person"], ["env.PINNED_KEY", null],
    ]);
  }, 120_000);

  it("gives a person's card when the report may not read the field, and when the asking lead may not", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const other = await f.hire("Other");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, other.id]);
    const secret = await f.pointer();
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expect(await f.agentEnv(report.id)).toEqual({});

    const g = await readCheckCompany(state.server);
    const gReport = await g.hire("Report");
    await g.connect(PROVIDER_TOKEN, [gReport.id]);
    const gSecret = await g.pointer();
    expect(g.isCard(await g.ask(g.lead, gSecret.id, gReport.id))).toBe(true);
    expect(await f.records()).toEqual([]);
    expect(await g.records()).toEqual([]);
  }, 120_000);

  it("decides an agent hired after the pointer exists by what the connection gives it now", async () => {
    const f = await readCheckCompany(state.server);
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id]);
    const secret = await f.pointer();
    const hired = await f.hire("Hired later");
    expect(f.isCard(await f.ask(f.lead, secret.id, hired.id))).toBe(true);
    await connection.give([f.lead.id, hired.id]);
    expect(f.applied(await f.ask(f.lead, secret.id, hired.id, "env.OTHER_KEY"))).toBe(true);
  }, 120_000);

  it("counts a connection only when its own credential is the provider's token, and any such connection the agent holds", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const other = await f.hire("Other");
    await f.connect(OTHER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    // A second connection, whose credential is the provider's token, serves the lead and the other agent, which holds
    // only this one: both pass through it.
    await f.connect(PROVIDER_TOKEN, [f.lead.id, other.id]);
    expect(f.applied(await f.ask(f.lead, secret.id, other.id))).toBe(true);
    expect(await f.records()).toEqual([expect.objectContaining({ agentId: other.id, secretId: secret.id })]);
    // Neither token is in anything the routes return about the secret or the requests.
    const shown = JSON.stringify([await f.accessEvents(secret.id), f.ok(await f.board("GET", `/companies/${f.companyId}/secret-proposals`))]);
    expect(shown).not.toContain(PROVIDER_TOKEN);
    expect(shown).not.toContain(OTHER_TOKEN);
  }, 120_000);

  it("treats Ask first on the read action as withholding, and so a pointer whose reference is not made of ids", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const byNames = await f.pointer("op://Engineering/Deploy key/credential");
    expect(f.isCard(await f.ask(f.lead, byNames.id, report.id, "env.NAMED_KEY"))).toBe(true);
    await f.toolPolicy({ name: "Review 1Password", policyType: "require_approval", selectors: { connectionId: connection.connectionId } });
    const secret = await f.pointer();
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expect(await f.records()).toEqual([]);
  }, 120_000);

  it("treats an outdated action catalog as withholding, as a call through the connection is then refused", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    // The catalog as an earlier release's actions left it, until a refresh.
    await state.server.db.update(toolCatalogEntries).set({ versionHash: "an-earlier-release" })
      .where(eq(toolCatalogEntries.connectionId, connection.connectionId));
    expect(f.isCard(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expect(await f.records()).toEqual([]);
  }, 120_000);

  it("withholds while the connection's application is not active, as the connection then offers nobody its actions", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const other = await f.hire("Other");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id, other.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    const run = await f.runningRun(report.id, f.projectId);
    const setApplication = async (status: "draft" | "active") =>
      f.ok(await f.board("PATCH", `/tool-applications/${connection.applicationId}`, { status }));
    await setApplication("draft");
    expect({ connection: await f.readThroughConnection(run, secret.externalRef!), binding: await f.read(run, secret.key) })
      .toEqual({ connection: null, binding: WITHHELD });
    expect(f.isCard(await f.ask(f.lead, secret.id, other.id))).toBe(true);
    await setApplication("active");
    expect({ connection: await f.readThroughConnection(run, secret.externalRef!), binding: await f.read(run, secret.key) })
      .toEqual({ connection: REACHED_THE_CONNECTOR, binding: REACHED_THE_PROVIDER });
    expect(f.applied(await f.ask(f.lead, secret.id, other.id, "env.OTHER_KEY"))).toBe(true);
  }, 120_000);

  it("starts a run without the variable when the connection blocks the report after the binding was applied", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    await f.toolPolicy({ name: "No vault for the report", policyType: "block", selectors: { connectionId: connection.connectionId, agentId: report.id } });
    const started = await f.runOnTask(report.id);
    expectWithheld(started, "connection_withholds");
    expect(started.run.contextSnapshot.paperclipSecrets.withheld[0].reason).toBe(WITHHELD_REASON);
    // The access record holds the refusal for this run, and no read of the provider: the run would have failed on one.
    const events = (await f.accessEvents(secret.id)).filter((event) => event.heartbeatRunId === started.run.id);
    expect(events).toEqual([expect.objectContaining({ outcome: "failure", errorCode: "connection_withholds", configPath: "env.DEPLOY_KEY" })]);
  }, 180_000);

  it("withholds on a task in a project the connection is blocked for, and refuses an on-demand read there only", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const mail = await f.project("Mail");
    await f.toolPolicy({ name: "Mail tasks never read the vault", policyType: "block", selectors: { projectId: mail } });
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expectWithheld(await f.runOnTask(report.id, { projectId: mail }), "connection_withholds");

    const read = (run: { api: (method: string, route: string) => Promise<Reply> }) =>
      run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
    const onMail = await f.runningRun(report.id, mail);
    const refused = await read(onMail);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body).toMatchObject({ details: { code: "connection_withholds" } });
    expect(refused.body).not.toHaveProperty("value");
    // The same agent on a task elsewhere passes the check, and the read goes on to the provider.
    const elsewhere = await f.runningRun(report.id, f.projectId);
    const passed = await read(elsewhere);
    expect({ status: passed.status, code: passed.body?.details?.code }).toEqual(REACHED_THE_PROVIDER);
    const events = await f.accessEvents(secret.id);
    expect(events.filter((event) => event.heartbeatRunId === onMail.runId).map((event) => event.errorCode)).toEqual(["connection_withholds"]);
    expect(events.filter((event) => event.heartbeatRunId === elsewhere.runId).map((event) => event.errorCode)).toEqual([REACHED_THE_PROVIDER.code]);
  }, 180_000);

  it("checks and tells every turn on a task again: a turn that withheld a value is not reused for the next one", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    await f.toolPolicy({ name: "No vault for the report", policyType: "block", selectors: { connectionId: connection.connectionId, agentId: report.id } });
    // Two turns of one agent on one task, seconds apart: the second could start from the first one's prepared setup.
    const turns = await f.runOnTask(report.id, { comment: "Please deploy it again." });
    expect(turns.second!.run.id).not.toBe(turns.run.id);
    const events = await f.accessEvents(secret.id);
    for (const turn of [turns, turns.second!]) {
      expectWithheld(turn, "connection_withholds");
      expect(events.filter((event) => event.heartbeatRunId === turn.run.id).map((event) => event.errorCode)).toEqual(["connection_withholds"]);
    }
  }, 180_000);

  it("does not check a binding a person approved, and keeps no record of it", async () => {
    const f = await readCheckCompany(state.server);
    const reviewer = await f.hire("Reviewer");
    await f.connect(PROVIDER_TOKEN, [f.lead.id]);
    const secret = await f.pointer();
    const card = await f.ask(f.lead, secret.id, reviewer.id);
    expect(f.isCard(card)).toBe(true);
    f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));
    expect(await f.agentEnv(reviewer.id)).toMatchObject({ DEPLOY_KEY: { type: "secret_ref", secretId: secret.id } });
    expect(await f.records()).toEqual([]);
    const run = await f.runningRun(reviewer.id, f.projectId);
    const read = await run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
    expect({ status: read.status, code: read.body?.details?.code }).toEqual(REACHED_THE_PROVIDER);
    expect((await f.accessEvents(secret.id)).map((event) => event.errorCode)).toEqual([REACHED_THE_PROVIDER.code]);
  }, 120_000);

  it("lets a person take over a binding the policy made: asked for again where the connection now withholds it, and approved", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    const block = await f.toolPolicy({ name: "No vault for the report", policyType: "block", selectors: { connectionId: connection.connectionId, agentId: report.id } });
    const read = async () => {
      const run = await f.runningRun(report.id, f.projectId);
      const reply = await run.api("POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
      await run.end();
      return { status: reply.status, code: reply.body?.details?.code };
    };
    expect(await read()).toEqual({ status: 403, code: "connection_withholds" });
    // The run's notice says to ask again, so that a person decides: the same secret at the same path.
    const card = await f.ask(f.lead, secret.id, report.id);
    expect(f.isCard(card)).toBe(true);
    f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));
    expect(await f.agentEnv(report.id)).toMatchObject({ DEPLOY_KEY: { type: "secret_ref", secretId: secret.id } });
    expect(await f.records()).toEqual([]);
    // The binding is now the person's: it is no longer checked, and the read goes on to the provider.
    expect(await read()).toEqual(REACHED_THE_PROVIDER);
    // It stays theirs: with the block gone, the policy does not take it back when the lead asks once more.
    f.ok(await f.board("DELETE", `/companies/${f.companyId}/tools/policies/${block.id}`));
    const again = await f.lead.api("POST", "/agents/me/secret-proposals", {
      kind: "binding", secretId: secret.id, targetAgentId: report.id, configPath: "env.DEPLOY_KEY", justification: "Deploys need the key",
    });
    expect(again.status, JSON.stringify(again.body)).toBe(409);
    expect(await f.records()).toEqual([]);
  }, 120_000);

  it("stops delivering a policy-made binding once an admin marks its secret for a person", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    await f.setPolicy({ personApprovalSecretIds: [secret.id] });
    const started = await f.runOnTask(report.id);
    expectWithheld(started, "secret_marked_for_person");
    expect((await f.accessEvents(secret.id)).filter((event) => event.heartbeatRunId === started.run.id))
      .toEqual([expect.objectContaining({ outcome: "failure", errorCode: "secret_marked_for_person" })]);
  }, 180_000);

  it("forgets who made a binding when it is removed or pointed at another secret, and keeps it otherwise", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const secret = await f.pointer();
    expect(f.applied(await f.ask(f.lead, secret.id, report.id))).toBe(true);
    expect(f.applied(await f.ask(f.lead, secret.id, report.id, "env.SECOND_KEY"))).toBe(true);
    const paths = async () => (await f.records()).map((record) => record.configPath);
    expect(await paths()).toEqual(["env.DEPLOY_KEY", "env.SECOND_KEY"]);
    const binding = (secretId: string) => ({ type: "secret_ref", secretId, version: "latest" });
    const save = async (env: Record<string, unknown>) => f.ok(await f.board("PATCH", `/agents/${report.id}`, {
      adapterConfig: { command: process.execPath, args: REPORT_COMMAND, env },
    }));
    // A change of the agent's configuration that keeps both bindings keeps both records.
    await save({ DEPLOY_KEY: binding(secret.id), SECOND_KEY: binding(secret.id), PLAIN: { type: "plain", value: "not a secret" } });
    expect(await paths()).toEqual(["env.DEPLOY_KEY", "env.SECOND_KEY"]);
    // Removing one binding removes its record only.
    await save({ DEPLOY_KEY: binding(secret.id) });
    expect(await paths()).toEqual(["env.DEPLOY_KEY"]);
    // Pointing the path at another secret removes it too.
    const another = await f.pointer(ref("j".repeat(26)));
    await save({ DEPLOY_KEY: binding(another.id) });
    expect(await paths()).toEqual([]);
  }, 120_000);

  it("gives a person's card for the 1Password connection's own credential, which the binding change keeps from agents", async () => {
    const f = await readCheckCompany(state.server);
    const report = await f.hire("Report");
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, report.id]);
    const proposal = await f.ask(f.lead, connection.credentialId, report.id, "env.OP_SERVICE_ACCOUNT_TOKEN");
    expect(f.isCard(proposal)).toBe(true);
    expect(await f.agentEnv(report.id)).toEqual({});
    expect(await f.records()).toEqual([]);
  }, 120_000);
});

describe("a waiting binding, settled by the server process's own background work", () => {
  const state = useReadCheckServer(() => PROVIDER_TOKEN);
  const homes: string[] = [];
  afterAll(async () => {
    for (const home of homes) {
      // The server keeps its prepared runtime files read-only.
      await promisify(execFile)("chmod", ["-R", "u+rwX", home]);
      await rm(home, { recursive: true, force: true });
    }
  });

  it("asks the connection again when the target's conversations have ended, and gives a person's card when it no longer passes", async () => {
    const f = await readCheckCompany(state.server);
    const blocked = await f.hire("Blocked while it waits");
    const served = await f.hire("Served throughout");
    const refused = await f.hire("Item refused while waiting");
    const refusedItem = "b".repeat(26);
    const other = await f.pointer(ref(refusedItem));
    const connection = await f.connect(PROVIDER_TOKEN, [f.lead.id, blocked.id, served.id, refused.id]);
    const secret = await f.pointer();
    // All three reports are at work, so the bindings wait.
    const waits = [];
    for (const report of [blocked, served, refused]) {
      const run = await f.runningRun(report.id, f.projectId);
      const proposal = await f.ask(f.lead, report === refused ? other.id : secret.id, report.id);
      expect(proposal).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
      waits.push({ of: f, report, run, proposal });
    }
    // Another company, whose policy turns to approval while a request for the same item waits.
    const g = await readCheckCompany(state.server);
    const gReport = await g.hire("Item refused, policy turned to approval");
    await g.connect(PROVIDER_TOKEN, [g.lead.id, gReport.id]);
    const gRun = await g.runningRun(gReport.id, g.projectId);
    const gProposal = await g.ask(g.lead, (await g.pointer(ref(refusedItem))).id, gReport.id);
    expect(gProposal).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    waits.push({ of: g, report: gReport, run: gRun, proposal: gProposal });
    await g.setPolicy({ mode: "approval" });
    await f.toolPolicy({ name: "No vault for one report", policyType: "block", selectors: { connectionId: connection.connectionId, agentId: blocked.id } });
    await f.setPolicy({ personApprovalSecretIds: [other.id] });
    for (const { run } of waits) await run.end();

    // The server process settles the requests on the same database, with the new refused list.
    const home = await mkdtemp(join(tmpdir(), "paperclip-read-check-server-"));
    homes.push(home);
    await copyFile(process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE!, join(home, "master.key"));
    const server = await startServerProcess(state.server.databaseUrl, home, await freePort(), undefined, {
      PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: PROVIDER_TOKEN,
      PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: process.env.PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS!,
      PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: `${process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS},${refusedItem}`,
    });
    const settled = [];
    try {
      for (const { of, proposal } of waits) {
        settled.push(await until(async () => {
          const now = await of.proposal(proposal.id);
          return now.waitsFor === null ? now : null;
        }, "the server to settle the waiting binding"));
      }
    } finally {
      await server.stop();
    }
    const [card, applied, rejected, rejectedUnderApproval] = settled;
    for (const outcome of [rejected, rejectedUnderApproval]) {
      expect(outcome).toMatchObject({ status: "rejected", interactionId: null, resolutionReason: "This 1Password item is never served." });
    }
    expect(await f.agentEnv(refused.id)).toEqual({});
    expect(await g.agentEnv(gReport.id)).toEqual({});
    expect(f.isCard(card), JSON.stringify(card)).toBe(true);
    expect(await f.agentEnv(blocked.id)).toEqual({});
    expect(f.applied(applied), JSON.stringify(applied)).toBe(true);
    expect(await f.agentEnv(served.id)).toMatchObject({ DEPLOY_KEY: { type: "secret_ref", secretId: secret.id } });
    expect(await f.records()).toEqual([{ agentId: served.id, configPath: "env.DEPLOY_KEY", secretId: secret.id, proposalId: applied.id }]);
    // The person decides: the binding is theirs, so it has no record.
    f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));
    expect(await f.agentEnv(blocked.id)).toMatchObject({ DEPLOY_KEY: { type: "secret_ref", secretId: secret.id } });
    expect((await f.records()).map((record) => record.agentId)).toEqual([served.id]);
  }, 300_000);
});

describe("the migration that fills the record from bindings the policy already applied", () => {
  const state = useReadCheckServer(() => PROVIDER_TOKEN);

  it("records each binding the policy applied that still holds its secret at its path, and none a person approved", async () => {
    const server = state.server;
    const f = await readCheckCompany(server);
    const report = await f.hire("Report");
    const secret = f.ok(await f.board("POST", `/companies/${f.companyId}/secrets`, { name: "Deploy key", provider: "local_encrypted", value: "fixture-deploy-key", agentSort: "fine_for_agents" }), 201);
    const kept = await f.ask(f.lead, secret.id, report.id, "env.DEPLOY_KEY");
    expect(f.applied(kept)).toBe(true);
    expect(f.applied(await f.ask(f.lead, secret.id, report.id, "env.REMOVED_KEY"))).toBe(true);
    f.ok(await f.board("PATCH", `/agents/${report.id}`, {
      adapterConfig: { command: process.execPath, args: REPORT_COMMAND, env: { DEPLOY_KEY: { type: "secret_ref", secretId: secret.id, version: "latest" } } },
    }));
    await f.setPolicy({ mode: "approval" });
    const card = await f.ask(f.lead, secret.id, report.id, "env.APPROVED_KEY");
    expect(f.isCard(card)).toBe(true);
    f.ok(await f.board("POST", `/companies/${f.companyId}/secret-proposals/${card.id}/approve`, {}));

    // The database as it was before the migration: no table, and the migration not applied.
    const migrations = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../../packages/db");
    const file = readdirSync(join(migrations, "src/migrations")).find((name) => /^\d{4}_onepassword_read_check\.sql$/.test(name))!;
    const hash = createHash("sha256").update(readFileSync(join(migrations, "src/migrations", file), "utf8")).digest("hex");
    await server.db.execute(sql`drop table company_secret_policy_bindings`);
    const forgotten = await server.db.execute(sql`delete from drizzle.__drizzle_migrations where hash = ${hash} returning id`);
    expect(forgotten).toHaveLength(1);

    // The repository's migration command applies it.
    const { stdout } = await promisify(execFile)(join(migrations, "node_modules/.bin/tsx"), ["src/migrate.ts"], {
      cwd: migrations, env: { ...process.env, DATABASE_URL: server.databaseUrl }, timeout: 120_000,
    });
    expect(stdout).toContain("Applying 1 pending migration(s)...");
    expect(stdout).toContain("Migrations complete");
    expect(await f.records()).toEqual([{ agentId: report.id, configPath: "env.DEPLOY_KEY", secretId: secret.id, proposalId: kept.id }]);
  }, 240_000);
});
