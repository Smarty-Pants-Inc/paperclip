import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// A webhook that an agent adds starts nothing until a person, or the agent in so many words, turns it on. These tests
// start the real server as its own process and act on it only through its HTTP API: a person as the local board, the
// agent with its own API key, and a sender that knows only the webhook's address and key.
// Before the change, every case marked RED fails.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("webhooks that an agent adds to a routine, on the running server", () => {
  let server: Server;
  let companyId: string;
  let projectId: string;
  let agentId: string;
  let agentKey: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Webhook switches" })).id;
    projectId = (await server.api<Json>("create project", "POST", `/companies/${companyId}/projects`, { name: "Signals" })).id;
    agentId = await processAgent(server, companyId, "Signal agent", "echo worked", 5);
    agentKey = (await server.api<Json>("create agent key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  async function send(method: string, url: string, body?: unknown, headers: Record<string, string> = {}) {
    const response = await fetch(url.startsWith("http") ? url : `${server.base}/api${url}`, { method,
      headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    return { status: response.status, body: (text ? JSON.parse(text) : null) as Json };
  }
  const asPerson = (method: string, url: string, body?: unknown) => send(method, url, body);
  const asAgent = (method: string, url: string, body?: unknown) => send(method, url, body, { authorization: `Bearer ${agentKey}` });

  async function routine(title: string) {
    return (await server.api<Json>("create routine", "POST", `/companies/${companyId}/routines`, {
      title, description: "Look at the event.", projectId, assigneeAgentId: agentId, concurrencyPolicy: "always_enqueue",
    })).id as string;
  }
  async function addWebhook(as: typeof asAgent, routineId: string, body: Json = {}) {
    const added = await as("POST", `/routines/${routineId}/triggers`, { kind: "webhook", ...body });
    expect(added.status, JSON.stringify(added.body.error)).toBe(201);
    return added.body;
  }
  const event = (webhook: Json, body: Json) => send("POST", webhook.secretMaterial.webhookUrl, body, { authorization: `Bearer ${webhook.secretMaterial.webhookSecret}` });
  const runs = (routineId: string) => server.api<Json[]>("read runs", "GET", `/routines/${routineId}/runs`);
  const triggers = async (routineId: string) => (await server.api<Json>("read routine", "GET", `/routines/${routineId}`)).triggers as Json[];
  const taskOf = async (run: Json) => await until("the event's task", async () => await server.api<Json>("read task", "GET", `/issues/${run.linkedIssueId}`));

  it("RED on base: is off and refuses events until a person turns it on; then the event's contents reach the agent's task", async () => {
    const routineId = await routine("Asked for by a person");
    const webhook = await addWebhook(asAgent, routineId);
    expect(webhook.trigger).toMatchObject({ enabled: false, setupPending: false, signingMode: "app_webhook" });

    expect((await event(webhook, { what: "too early" })).status).toBe(409);
    expect(await runs(routineId)).toEqual([]);

    expect((await asPerson("PATCH", `/routine-triggers/${webhook.trigger.id}`, { enabled: true })).status).toBe(200);
    const accepted = await event(webhook, { what: "release 4.2 is out" });
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);
    expect((await taskOf(accepted.body)).description).toContain("release 4.2 is out");
    expect(await runs(routineId)).toHaveLength(1);
  }, 120_000);

  it("RED on base: setupPending alone leaves it off, so it refuses test events too", async () => {
    const routineId = await routine("Only setupPending");
    const webhook = await addWebhook(asAgent, routineId, { setupPending: true });
    expect(webhook.trigger).toMatchObject({ enabled: false, setupPending: true });
    expect((await event(webhook, { what: "test" })).status).toBe(409);
    // What the app does when a person closes the webhook's window.
    expect((await asPerson("PATCH", `/routine-triggers/${webhook.trigger.id}`, { setupPending: false })).status).toBe(200);
    expect((await event(webhook, { what: "real" })).status).toBe(409);
    expect(await runs(routineId)).toEqual([]);
  }, 60_000);

  it("an agent turns on the webhook for its own signal in so many words, and may test it first", async () => {
    const routineId = await routine("Its own build");
    const webhook = await addWebhook(asAgent, routineId, { enabled: true, setupPending: true });
    expect(webhook.trigger).toMatchObject({ enabled: true, setupPending: true });
    expect((await event(webhook, { build: "green" })).body).toMatchObject({ status: "test_received", routineStarted: false });
    expect(await runs(routineId)).toEqual([]);
    expect((await asAgent("PATCH", `/routine-triggers/${webhook.trigger.id}`, { setupPending: false })).status).toBe(200);
    expect((await event(webhook, { build: "green" })).status).toBe(202);
    expect(await runs(routineId)).toHaveLength(1);

    const direct = await addWebhook(asAgent, await routine("Its own build, live at once"), { enabled: true });
    expect((await event(direct, { build: "green" })).status).toBe(202);
  }, 60_000);

  it("RED on base: a person's webhook is on as before, and gets the mode that passes the event on", async () => {
    const routineId = await routine("A person's own");
    const webhook = await addWebhook(asPerson, routineId);
    expect(webhook.trigger).toMatchObject({ enabled: true, signingMode: "app_webhook" });
    const accepted = await event(webhook, { what: "from the person's app" });
    expect(accepted.status).toBe(202);
    expect((await taskOf(accepted.body)).description).toContain("from the person's app");
  }, 60_000);

  it("a named mode stays, also when a saved webhook is changed; other kinds of start are on as before", async () => {
    const routineId = await routine("Named mode");
    const saved = await addWebhook(asPerson, routineId, { signingMode: "bearer" });
    expect((await asAgent("PATCH", `/routine-triggers/${saved.trigger.id}`, { label: "Build" })).body).toMatchObject({ signingMode: "bearer", enabled: true, label: "Build" });
    const schedule = await asAgent("POST", `/routines/${routineId}/triggers`, { kind: "schedule", cronExpression: "0 9 1 1 *", timezone: "UTC" });
    expect(schedule.body.trigger).toMatchObject({ kind: "schedule", enabled: true });
    expect((await asAgent("POST", `/routines/${routineId}/triggers`, { kind: "api" })).body.trigger).toMatchObject({ kind: "api", enabled: true });
  }, 60_000);

  it("an import that names no mode stays on bearer, and on", async () => {
    const files = {
      "COMPANY.md": "---\nname: Imported\nslug: imported\n---\n",
      "tasks/hook/TASK.md": "---\nname: Imported hook\nslug: hook\nrecurring: true\n---\nAnswer the hook.\n",
      ".paperclip.yaml": "schema: paperclip/v1\nroutines:\n  hook:\n    triggers:\n      - kind: webhook\n",
    };
    const imported = await asPerson("POST", "/companies/import", { source: { type: "inline", files }, collisionStrategy: "rename",
      include: { company: false, agents: false, projects: false, issues: true, skills: false }, target: { mode: "existing_company", companyId } });
    expect(imported.status, JSON.stringify(imported.body)).toBeLessThan(300);
    const routines = await server.api<Json[]>("list routines", "GET", `/companies/${companyId}/routines`);
    const made = routines.find((row) => row.title === "Imported hook")!;
    expect((await triggers(made.id))[0]).toMatchObject({ kind: "webhook", signingMode: "bearer", enabled: true });
  }, 60_000);

  it("RED on base: the refusal of a webhook without a key names the mode that passes the event on", async () => {
    const refused = await asAgent("POST", `/routines/${await routine("No key")}/triggers`, { kind: "webhook", signingMode: "none" });
    expect(refused.status).toBe(403);
    expect(refused.body.error).toMatch(/^Agents can only create authenticated webhook triggers\. .*`signingMode: app_webhook`/);
  }, 60_000);

  /** A routine with a webhook and a schedule that are both on, and the revision that says so. */
  async function bothOn(title: string) {
    const routineId = await routine(title);
    const schedule = (await asPerson("POST", `/routines/${routineId}/triggers`, { kind: "schedule", cronExpression: "0 9 1 1 *", timezone: "UTC" })).body.trigger as Json;
    const webhook = await addWebhook(asPerson, routineId);
    return { routineId, schedule, webhook, revisionId: webhook.revision.id as string };
  }
  const restore = async (as: typeof asAgent, routineId: string, revisionId: string) => {
    const restored = await as("POST", `/routines/${routineId}/revisions/${revisionId}/restore`, {});
    expect(restored.status, JSON.stringify(restored.body.error)).toBe(200);
    return restored.body;
  };
  const turnOff = async (trigger: Json) => expect((await asPerson("PATCH", `/routine-triggers/${trigger.id}`, { enabled: false })).status).toBe(200);

  it("RED on base: an agent's restore leaves a webhook off that a person paused; schedules follow the old version", async () => {
    const { routineId, schedule, webhook, revisionId } = await bothOn("Agent restores");
    await turnOff(webhook.trigger);
    await turnOff(schedule);
    const { revision } = await restore(asAgent, routineId, revisionId);
    const now = await triggers(routineId);
    expect(now.find((row) => row.id === webhook.trigger.id)).toMatchObject({ enabled: false });
    expect(now.find((row) => row.id === schedule.id)).toMatchObject({ enabled: true });
    // The new version says what is really on.
    expect(revision.snapshot.triggers.find((row: Json) => row.id === webhook.trigger.id)).toMatchObject({ enabled: false });
    expect((await event(webhook, { what: "still paused" })).status).toBe(409);
    expect(await runs(routineId)).toEqual([]);
  }, 60_000);

  it("RED on base: a webhook that an agent's restore makes anew, or brings back after its removal, starts off", async () => {
    const deleted = await bothOn("Agent restores a deleted one");
    expect((await asPerson("DELETE", `/routine-triggers/${deleted.webhook.trigger.id}`)).status).toBe(204);
    const { secretMaterials: [secretMaterial] } = await restore(asAgent, deleted.routineId, deleted.revisionId);
    expect((await triggers(deleted.routineId)).find((row) => row.kind === "webhook")).toMatchObject({ enabled: false });
    expect((await event({ secretMaterial }, { what: "made anew" })).status).toBe(409);

    const removed = await bothOn("Agent restores a removed one");
    expect((await asPerson("PATCH", `/routine-triggers/${removed.webhook.trigger.id}`, { archived: true })).status).toBe(200);
    await restore(asAgent, removed.routineId, removed.revisionId);
    expect((await triggers(removed.routineId)).find((row) => row.kind === "webhook")).toMatchObject({ enabled: false });
    expect((await event(removed.webhook, { what: "brought back" })).status).toBe(409);
  }, 60_000);

  it("RED on base: an agent's restore doesn't end a person's test", async () => {
    const { routineId, webhook, revisionId } = await bothOn("Agent restores during a test");
    expect((await asPerson("PATCH", `/routine-triggers/${webhook.trigger.id}`, { setupPending: true })).status).toBe(200);
    await restore(asAgent, routineId, revisionId);
    expect((await event(webhook, { what: "test" })).body).toMatchObject({ status: "test_received", routineStarted: false });
    expect(await runs(routineId)).toEqual([]);
  }, 60_000);

  it("a webhook that is on stays on through an agent's restore, unless the old version had it off", async () => {
    const { routineId, webhook, revisionId } = await bothOn("Agent restores a live one");
    await turnOff(webhook.trigger);
    const [off] = await server.api<Json[]>("list revisions", "GET", `/routines/${routineId}/revisions`);
    expect((await asPerson("PATCH", `/routine-triggers/${webhook.trigger.id}`, { enabled: true })).status).toBe(200);
    await restore(asAgent, routineId, revisionId);
    expect((await event(webhook, { what: "still on" })).status).toBe(202);
    await restore(asAgent, routineId, off!.id);
    expect((await event(webhook, { what: "off in that version" })).status).toBe(409);
  }, 60_000);

  it("a person's restore brings each webhook back as it was", async () => {
    const { routineId, webhook, revisionId } = await bothOn("Person restores");
    await turnOff(webhook.trigger);
    await restore(asPerson, routineId, revisionId);
    expect((await event(webhook, { what: "back on" })).status).toBe(202);

    const deleted = await bothOn("Person restores a deleted one");
    expect((await asPerson("DELETE", `/routine-triggers/${deleted.webhook.trigger.id}`)).status).toBe(204);
    const { secretMaterials: [secretMaterial] } = await restore(asPerson, deleted.routineId, deleted.revisionId);
    expect((await event({ secretMaterial }, { what: "made anew" })).status).toBe(202);
  }, 60_000);
});
