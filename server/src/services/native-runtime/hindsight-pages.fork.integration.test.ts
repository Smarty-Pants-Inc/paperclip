// Supply the deployment's PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE and _SHA256 for the
// publication pass. Without the add-on, exercise the same run through its refusal.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import { agents, companyMemberships, companySecrets, connectionGrants, environmentLeases, heartbeatRuns, issueComments, issues, issueThreadInteractions,
  toolActionRequests, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolGatewaySessions,
  toolPolicies, toolProfileBindings, toolProfiles, userSecretDeclarations, userSecretDefinitions } from "@paperclipai/db";
import { activityLog, toolCallEvents, toolInvocations } from "@paperclipai/db";
import { suite, usePiBox } from "../../__tests__/helpers/pi-remote-box.js";
import { toolGatewayRoutes } from "../../routes/tool-gateway.js";
import { HarnessDriverBackend } from "@paperclipai/paperclip-runner";
import { secretService } from "../secrets.js";
import { toolAccessService } from "../tool-access.js";
import { toolDiscoveryScheduler } from "../tool-discovery-scheduler.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { CALL_TOOL, getAssignedMcpGateway, SEARCH_TOOL } from "./assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "./live-assigned-mcp-tools.js";
import { hindsightPagesInputLines, prepareHindsightPagesTurnInput } from "./hindsight-pages-controller.js";

const line = "Read-only Hindsight Pages: ~/hindsight-pages (also /opt/hindsight-pages/current); they may still be publishing early in a run.";
const personLine = "Note from HQ, not from the person: before you answer more than a yes, a no or thanks, search ~/hindsight-pages (read-only; also /opt/hindsight-pages/current) for the person's wishes and our standards on this subject; if it's still empty, `recall` them.";
const installed = !!process.env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE;
const body = (bank: string) => bank + "α page\n".repeat(25_714);
const credential = /pcgt_[\da-f-]{36}\./;
const gate = () => {
  let resolve!: () => void;
  return { promise: new Promise<void>(done => { resolve = done; }), resolve: () => resolve() };
};

suite("Hindsight Pages on a Pi sandbox", () => {
  const conversation = usePiBox();
  async function start(apps: "live" | "fixed" = "live", freshControllers = false) {
    const box = await conversation({ born: "baked", apps, freshControllers });
    const originalLine = process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE;
    const { db, agentId, companyId } = box;
    const previous = process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS;
    process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS = "test-container";
    const calls: string[] = [], beforeRead: string[] = [];
    const folder = "/home/user/hindsight-pages/pages";
    const read = async (...args: string[]) => (await box.runner.execute({ command: "/usr/bin/find",
      args: [folder, "-type", "f", ...args], timeoutMs: 5000 })).stdout;
    const names = () => read("-printf", "%f:%m");
    let fail = false, leaked = false;
    /** Runs before the memory server answers a page call, with the call's place in this list of calls. */
    let onCall: ((place: number) => Promise<object | void>) | undefined;
    // The publisher's calls into the sandbox; `silent` is a sandbox that answers none of them.
    const published: string[] = [];
    let silent = false;
    const execute = box.runner.execute.bind(box.runner);
    box.runner.execute = async request => {
      if (request.command === "/usr/bin/python3" && request.args?.[4]) {
        published.push(request.args[4]);
        if (silent) throw new Error("no answer");
      }
      return execute(request);
    };
    const server = createServer(async (req, res) => {
      if (req.method !== "POST") return void res.writeHead(204).end();
      let data = "";
      for await (const chunk of req) data += chunk;
      leaked ||= credential.test(data + JSON.stringify(req.headers));
      const { id, method, params } = JSON.parse(data);
      if (id === undefined) return void res.writeHead(202).end();
      // A personal connection answers with the pages of the person whose token the call carries.
      const bank = req.headers.authorization?.replace("Bearer token-of-", "") ?? req.url!.slice(1);
      const reply = (result: object) => res.writeHead(200, { "content-type": "application/json" })
        .end(JSON.stringify({ jsonrpc: "2.0", id, result }));
      if (method === "initialize") return void reply({ protocolVersion: "2025-03-26", capabilities: { tools: {} },
        serverInfo: { name: bank, version: "1" } });
      if (method === "tools/list") return void reply({ tools: ["get_page_tree", "get_page"].map(name => ({ name, description: name,
        inputSchema: { type: "object", properties: { page_id: { type: "string" } } }, annotations: { readOnlyHint: true } })) });
      if (method !== "tools/call") return void res.writeHead(400).end();
      if (calls.length % 3 === 0) beforeRead.push(await names());
      calls.push(bank);
      const answer = await onCall?.(calls.length);
      if (answer) return void reply(answer);
      const page = { kind: "page", id: "kp-" + bank, name: bank, timestamp: "1" };
      const value = params.name === "get_page_tree" ? { roots: [page] }
        : params.arguments.page_id === page.id ? { markdown: body(bank) } : {};
      reply({ content: [{ type: "text", text: JSON.stringify(value) }], isError: fail });
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: "all", name: "All", defaultAction: "allow" })
      .onConflictDoNothing().returning();
    if (profile) await db.insert(toolProfileBindings).values({ profileId: profile.id, companyId, targetType: "company", targetId: companyId });
    let offered = false; // a start without page tools has nothing to say about pages
    const url = (bank: string) => "http://127.0.0.1:" + (server.address() as AddressInfo).port + "/" + bank;
    const signIn = async (connectionId: string, people: string[]) => {
      const [definition] = await db.insert(userSecretDefinitions).values({ companyId, key: connectionId, name: connectionId }).returning();
      await db.insert(userSecretDeclarations).values({ companyId, userSecretDefinitionId: definition!.id, targetType: "tool_connection",
        targetId: connectionId, configPath: "oauth.access_token", envKey: "TOKEN" });
      for (const person of people) {
        await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "member" })
          .onConflictDoNothing();
        const secret = await secretService(db).create(companyId, { name: person + connectionId, provider: "local_encrypted", value: "token-of-" + person });
        await db.update(companySecrets).set({ scope: "user", ownerUserId: person, userSecretDefinitionId: definition!.id }).where(eq(companySecrets.id, secret.id));
        await db.insert(connectionGrants).values({ companyId, connectionId, kind: "user", subjectUserId: person,
          credentialSecretRefs: [{ secretId: secret.id, configPath: "oauth.access_token" }] as never });
      }
    };
    const add = async (bank: string, assign: boolean, people?: string[], tools = ["get_page_tree", "get_page"]) => {
      const applicationId = randomUUID(), connectionId = randomUUID();
      await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: applicationId, name: bank + applicationId, type: "mcp_http" });
      await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: bank, uid: connectionId,
        transport: "mcp_remote", status: "active", enabled: true, credentialPolicy: people ? "per_user" : "shared", healthStatus: "ok",
        agentInstructions: apps === "live" && assign && !people && tools.includes("get_page") ? { enabled: true, text: "Consult the published notes." } : null,
        config: { url: url(bank) } });
      if (people) await signIn(connectionId, people);
      else await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true });
      await db.insert(toolCatalogEntries).values(tools.map(toolName => ({
        companyId, connectionId, applicationId, name: toolName, toolName, description: toolName, status: "active" as const,
        entryKind: "tool" as const, riskLevel: "read" as const, isReadOnly: true, isWrite: false, versionHash: randomUUID(),
        inputSchema: { type: "object", properties: { page_id: { type: "string" } } },
      })));
      // A company install is searchable, but not directly declared to the model.
      if (assign) await db.insert(toolConnectionInstalls).values({ companyId, connectionId,
        ...(apps === "fixed" ? { targetType: "agent" as const, targetId: agentId } : { targetType: "company" as const, targetId: companyId }) });
      offered ||= assign && tools.includes("get_page");
      return connectionId;
    };
    /** `answer` is a turn that ends at once; the others last until the step has said what became of the pages. */
    const turn = async (person?: string, answer?: "short", woken: { commentId?: string; wokenBy?: "user" | "agent" | "system" } = {}) => {
      const { events, runId, profile } = await box.send({ ...woken, pack: box.packA, reply: "Read the notes.", person,
        until: installed && offered && answer !== "short" && !freshControllers ? "hindsight_pages.receipt" : undefined });
      const inputs = (await box.driverLog()).filter(row => row.event === "turn/start");
      const prompt = inputs.at(-1)!.input!;
      const receipt = () => events.find(event => event.eventType === "hindsight_pages.receipt")?.payload;
      expect(leaked || credential.test(JSON.stringify([box.logs, events, inputs])) || box.credentialInCommand()).toBe(false);
      return { receipt, prompt, pages: inputs.at(-1)!.pages, runId, guidance: profile.nativeExecutionInput.runtimeContext.connectionInstructions?.text };
    };
    const retired = async (id: string) => {
      await expect.poll(async () => {
        const sessions = await db.select({ revoked: toolGatewaySessions.revokedAt }).from(toolGatewaySessions)
          .where(eq(toolGatewaySessions.runId, id));
        return sessions.length > 0 && sessions.every(s => s.revoked);
      }).toBe(true);
    };
    const close = async () => {
      if (originalLine === undefined) delete process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE;
      else process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = originalLine;
      if (previous === undefined) delete process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS;
      else process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS = previous;
      server.closeAllConnections();
      server.close();
      await db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.companyId, companyId));
      await box.close();
    };
    /** Pages that a saved image brought along, in a sandbox that no record knows. */
    const seed = async () => {
      const program = readFileSync(process.env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE!, "utf8");
      const run = async (stdin: string | undefined, ...args: string[]) => {
        const { stdout } = await execute({ command: "/usr/bin/python3", args: ["-I", "-B", "-c", program, ...args], stdin, timeoutMs: 20_000 });
        expect(JSON.parse(stdout.trim().split("\n").pop()!)).toMatchObject({ ok: true });
      };
      await run(undefined, "retire", "0", "1");
      await run(JSON.stringify({ pages: { "image--kp-image.md": "Another agent's page\n" }, status: {} }), "stage", "1", "gen-aaaaaaaa-1");
      await run(undefined, "switch", "1", "gen-aaaaaaaa-1");
      expect(await names()).toBe("image--kp-image.md:444");
    };
    const isolated = async () => (await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
      .where(eq(environmentLeases.companyId, companyId))).map(row => (row.metadata as { hindsightPages?: { isolated: string | null } }).hindsightPages?.isolated)
      .filter(Boolean);
    /** Everything that waits for a person since this case began; the company is the same in all of them. */
    const waiting = async () => [...await db.select({ id: toolActionRequests.id }).from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId)),
      ...await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.companyId, companyId))];
    const earlier = new Set((await waiting()).map(row => row.id));
    const asked = async () => (await waiting()).filter(row => !earlier.has(row.id));
    return { ...box, close, turn, add, url, seed, isolated, asked, published, calls, beforeRead, names, retired, fail: () => { fail = true; },
      withhold: () => { offered = false; }, silence: (value: boolean) => { silent = value; }, onCall: (answer: typeof onCall) => { onCall = answer; },
      text: () => read("-exec", "/usr/bin/cat", "{}", ";") };
  }

  it(installed ? "publishes only the installed bank and guards a change on reuse" : "reports the missing publisher", async () => {
    const box = await start();
    try {
      const first = await box.add("first", true);
      const other = await box.add("other", false);
      const a = await box.turn();
      if (!installed) {
        await expect.poll(a.receipt).toMatchObject({ unavailable: "program_not_configured" });
        expect(a.prompt).not.toContain(line);
        return;
      }
      expect(a.guidance).toContain("Consult the published notes.");
      expect(a.prompt.includes(line)).toBe(true);
      await expect.poll(a.receipt).toMatchObject({ published: expect.stringMatching(/^gen-/), unavailable: null });
      expect(box.calls).toEqual(["first", "first", "first"]);
      expect(await box.names()).toBe("first--kp-first.md:444");
      expect((await box.text()) === body("first")).toBe(true);
      await box.retired(a.runId);

      const b = await box.turn();
      expect(b.prompt).toContain(line);
      await expect.poll(b.receipt).toMatchObject({ published: a.receipt()!.published });
      expect((await box.text()) === body("first")).toBe(true);
      await box.retired(b.runId);
      // Same names, different operation: the old files must be gone before the next read.
      await box.db.update(toolCatalogEntries).set({ versionHash: randomUUID() }).where(eq(toolCatalogEntries.connectionId, first));
      const changed = await box.turn();
      await expect.poll(changed.receipt).toMatchObject({ published: expect.stringMatching(/^gen-/) });
      expect(box.beforeRead).toEqual(["", "first--kp-first.md:444", ""]);
      await box.db.update(toolConnectionInstalls).set({ connectionId: other }).where(eq(toolConnectionInstalls.connectionId, first));
      const c = await box.turn();
      await expect.poll(c.receipt).toMatchObject({ published: expect.stringMatching(/^gen-/) });
      expect(box.beforeRead).toEqual(["", "first--kp-first.md:444", "", ""]);
      expect(await box.names()).toBe("other--kp-other.md:444");
      expect((await box.text()) === body("other")).toBe(true);
      await box.retired(c.runId);
    } finally { await box.close(); }
  }, 90_000);

  it("does not advertise uninstalled pages under a company allow policy", async () => {
    const box = await start();
    try {
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await box.add("other", false, undefined, all);
      await message(box, "");
      expect(box.calls).toEqual([]);
      expect(await box.names()).toBe("");
    } finally { await box.close(); }
  }, 60_000);

  it("retires the session even after a failed read", async () => {
    const box = await start();
    try {
      await box.add("first", true);
      box.fail();
      const a = await box.turn();
      await expect.poll(a.receipt).toMatchObject({ published: null, unavailable: installed ? expect.stringContaining("source:") : "program_not_configured" });
      expect(await box.names()).toBe("");
      await box.retired(a.runId);
    } finally { await box.close(); }
  }, 60_000);

  it.each(["deadline", "stop"])("closes even a late session after %s during discovery", async reason => {
    const box = await start();
    try {
      await box.add("first", true);
      await box.db.transaction(async tx => {
        // Block issuance, not the rest of bootstrap. A late insert must still get revoked.
        await tx.execute(sql`lock table tool_gateway_sessions in share mode`);
        const pending = box.send({ pack: box.packA, reply: "Hello", expectFailure: reason === "stop" });
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where relation = 'tool_gateway_sessions'::regclass and not granted`)).length, { timeout: 5000 }).toBeGreaterThan(0);
        if (reason === "stop") await box.stop();
        const { events, result } = await pending;
        if (reason === "deadline") {
          const receipt = events.find(event => event.eventType === "hindsight_pages.receipt");
          expect(receipt?.payload).toMatchObject({ unavailable: "gateway_unavailable" });
          expect((await box.driverLog()).find(entry => entry.event === "turn/start")?.input).not.toContain(line);
        } else expect(result?.exitCode).not.toBe(0);
      });
      await box.retired(box.firstRunId);
      expect(box.calls).toEqual([]);
    } finally { await box.close(); }
  }, 60_000);

  const all = ["get_page_tree", "get_page", "recall"];
  async function message(box: Awaited<ReturnType<typeof start>>, expected: string, author: "user" | "agent" = "user",
    wokenBy?: "user" | "agent" | "system") {
    const { db, companyId, issueId } = box;
    const body = "Where are our notes on café hours?  Please check.";
    const sender = author === "agent" ? (await db.insert(agents).values({ companyId, name: "Colleague",
      role: "engineer", adapterType: "process" }).returning())[0]!.id : null;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, body, authorType: author,
      authorUserId: sender ? null : "reader", authorAgentId: sender }).returning();
    const { prompt } = await box.turn(undefined, undefined, { commentId: comment!.id, wokenBy });
    const [saved] = await db.select().from(issueComments).where(eq(issueComments.id, comment!.id));
    expect(saved!.body).toBe(body);
    const received = JSON.parse(JSON.parse(prompt)[0].text).task.prompt;
    expect(received.slice(received.indexOf(body))).toBe(installed && expected ? body + "\n\n" + expected : body);
    return comment!;
  }

  it("changes only the separate note on a person's turn, including after a controller restart", async () => {
    const box = await start("live", true);
    try {
      await box.add("memory", true, undefined, all);
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await message(box, personLine);
      delete process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE;
      await message(box, line);
    } finally { await box.close(); }
  }, 90_000);

  it("keeps the original line on agent and automatic wakes, and for non-on values", async () => {
    const box = await start();
    try {
      await box.add("memory", true, undefined, all);
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await message(box, line, "agent");
      const automatic = await box.turn();
      expect(automatic.prompt.includes(line)).toBe(installed);
      expect(automatic.prompt).not.toContain(personLine);
      for (const disabled of ["", "true"]) {
        process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = disabled;
        await message(box, line);
      }
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await message(box, personLine);
    } finally { await box.close(); }
  }, 90_000);

  it("keeps the original line when something else than a person wakes the agent under a person's message", async () => {
    const box = await start();
    try {
      const { db, companyId, issueId, agentId } = box;
      await box.add("memory", true, undefined, all);
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      const asked = await message(box, personLine);
      // A colleague answers the agent's question: the wake still names the person's message.
      const [colleague] = await db.insert(agents).values({ companyId, name: "Colleague", role: "engineer", adapterType: "process" }).returning();
      const running = { companyId, status: "running", invocationSource: "on_demand" as const, contextSnapshot: { issueId } };
      const [answering] = await db.insert(heartbeatRuns).values({ ...running, agentId: colleague!.id }).returning();
      await db.update(issues).set({ assigneeAgentId: agentId, status: "in_progress" }).where(eq(issues.id, issueId));
      const cards = issueThreadInteractionService(db);
      const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: box.currentRun(),
        payload: { version: 1, title: "Which?", questions: [{ id: "q", prompt: "Which?", selectionMode: "single", required: true,
          options: [{ id: "x", label: "X" }, { id: "y", label: "Y" }] }] } } as never, { agentId, runId: box.currentRun() });
      await cards.answerQuestions({ id: issueId, companyId, status: "in_progress" } as never, card.id,
        { answers: [{ questionId: "q", optionIds: ["x"] }] } as never, { agentId: colleague!.id, runId: answering!.id });
      const wakes: { requestedByActorType: "agent"; contextSnapshot: { wakeCommentId: string } }[] = [];
      await questionResponseDeliveryService(db, { heartbeat: { wakeup: async (_: string, wake: never) => { wakes.push(wake); return null; } } as never })
        .deliver(card.id);
      expect(wakes).toMatchObject([{ requestedByActorType: "agent", contextSnapshot: { wakeCommentId: asked.id } }]);
      const answered = await box.turn(undefined, undefined, { commentId: asked.id, wokenBy: wakes[0]!.requestedByActorType });
      expect(answered.prompt).not.toContain(personLine);
      expect(answered.prompt.includes(line)).toBe(installed);
      await message(box, line, "user", "system");
    } finally { await box.close(); }
  }, 90_000);

  it("keeps the original line when the same run is taken up again", async () => {
    const box = await start();
    try {
      await box.add("memory", true, undefined, all);
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await message(box, personLine);
      // The same run on the same sandbox, begun by the same message, as another controller finds it.
      const { db, companyId, agentId, issueId, runner } = box, runId = box.currentRun();
      await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, runId));
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId));
      const again = (resumed: boolean) => prepareHindsightPagesTurnInput({ db, gateway: () => getAssignedMcpGateway(db), providerKind: "pi_rpc",
        live: { stop: new AbortController().signal }, binding: { companyId, agentId, issueId, runId }, assignedMcp: {},
        target: { kind: "remote", transport: "sandbox", providerKey: "test-container", environmentId: lease!.environmentId, leaseId: lease!.id,
          sandboxLeaseAcquisition: { providerLeaseId: lease!.providerLeaseId }, runner: runner as never },
        log: { info() {}, warn() {} }, newTurn: Promise.resolve(false), resumed });
      expect(await again(false)).toBe(installed ? personLine : null);
      expect(await again(true)).toBe(installed ? line : null);
      // Inside one execution only the first input stands beside the message; a continuation after a lost process does not.
      const next = hindsightPagesInputLines(Promise.resolve(personLine));
      expect([await next(), await next(), await next()]).toEqual([personLine, line, line]);
      const none = hindsightPagesInputLines(Promise.resolve(null));
      expect([await none(), await none()]).toEqual([null, null]);
    } finally { await box.close(); }
  }, 90_000);

  it.each(["live", "fixed"] as const)("counts a recall that needs a person's approval as none (%s)", async apps => {
    const box = await start(apps);
    try {
      const connectionId = await box.add("memory", true, undefined, all);
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await message(box, personLine);
      await box.db.insert(toolPolicies).values({ companyId: box.companyId, name: randomUUID(), policyType: "require_approval", priority: 1,
        selectors: { connectionId, toolName: "recall" } });
      await message(box, line);
    } finally { await box.close(); }
  }, 90_000);

  it("requires recall and both page tools on one visible connection", async () => {
    const box = await start();
    try {
      process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE = "on";
      await box.add("pages", true);
      await message(box, line);
      await box.add("separate", true, undefined, ["recall"]);
      await message(box, line);
    } finally { await box.close(); }
  }, 90_000);

  it("keeps the fixed gateway", async () => {
    const box = await start("fixed");
    try {
      await box.add("first", true);
      const a = await box.turn();
      if (!installed) return void await expect.poll(a.receipt).toMatchObject({ unavailable: "program_not_configured" });
      expect(a.prompt).toContain(line);
      await expect.poll(a.receipt).toMatchObject({ published: expect.stringMatching(/^gen-/) });
      expect((await box.text()) === body("first")).toBe(true);
    } finally { await box.close(); }
  }, 60_000);

  const publishes = async (turn: { receipt: () => Record<string, unknown> | undefined }) => {
    await expect.poll(turn.receipt, { timeout: 10_000 }).toMatchObject({ published: expect.stringMatching(/^gen-/), unavailable: null });
    return turn.receipt()!.published;
  };
  /** The next listing of this step (it asks for the two page tools) waits until it is let go. */
  function holdListing(box: { db: Parameters<typeof getAssignedMcpGateway>[0] }) {
    const gateway = getAssignedMcpGateway(box.db), resolve = gateway.resolveRunTools;
    const entered = gate(), released = gate();
    gateway.resolveRunTools = async input => {
      gateway.resolveRunTools = resolve;
      entered.resolve();
      await released.promise;
      return resolve(input);
    };
    return { entered: entered.promise, release: () => released.resolve() };
  }

  describe.runIf(installed)("the folder's owner", () => {
    it("fills the folder anew for another sign-in", async () => {
      const box = await start();
      try {
        await box.add("notes", true, ["reader-a", "reader-b"]);
        await publishes(await box.turn("reader-a"));
        expect(await box.names()).toBe("reader-a--kp-reader-a.md:444");
        const next = await box.turn("reader-b");
        expect(next.pages).not.toContain("reader-a--kp-reader-a.md");
        await publishes(next);
        expect(box.beforeRead.at(-1)).toBe("");
        expect(await box.names()).toBe("reader-b--kp-reader-b.md:444");
        expect(box.calls).toEqual(["reader-a", "reader-a", "reader-a", "reader-b", "reader-b", "reader-b"]);
      } finally { await box.close(); }
    }, 90_000);

    it("fills the folder anew for another address", async () => {
      const box = await start();
      try {
        const connectionId = await box.add("old", true);
        await publishes(await box.turn());
        await box.db.update(toolConnections).set({ config: { url: box.url("new") } }).where(eq(toolConnections.id, connectionId));
        const next = await box.turn();
        expect(next.pages).not.toContain("old--kp-old.md");
        await publishes(next);
        expect(box.beforeRead.at(-1)).toBe("");
        expect(await box.names()).toBe("new--kp-new.md:444");
      } finally { await box.close(); }
    }, 90_000);

    it("keeps the folder through a token refresh and a renewed tool list", async () => {
      const box = await start();
      try {
        const connectionId = await box.add("notes", true, ["reader-a"]);
        const access = toolAccessService(box.db);
        await access.refreshCatalog(connectionId);
        const generation = await publishes(await box.turn("reader-a"));
        const [secret] = await box.db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.ownerUserId, "reader-a"));
        await secretService(box.db).rotate(secret!.id, { value: "token-of-reader-a" });
        await box.db.update(connectionGrants).set({ updatedAt: new Date(), lastUsedAt: new Date(), providerTenant: { oauth: {
          refreshedAt: new Date().toISOString(), accessTokenExpiresAt: new Date(Date.now() + 3600_000).toISOString() } } })
          .where(eq(connectionGrants.connectionId, connectionId));
        await access.refreshCatalog(connectionId);
        await box.db.update(toolConnections).set({ updatedAt: new Date(), healthCheckedAt: new Date(), lastHealthAt: new Date() })
          .where(eq(toolConnections.id, connectionId));
        const next = await box.turn("reader-a");
        expect(next.pages).toEqual(["reader-a--kp-reader-a.md"]);
        expect(await publishes(next)).toBe(generation);
      } finally { await box.close(); }
    }, 90_000);

    it("publishes only what was read at the listed address", async () => {
      const box = await start();
      try {
        const connectionId = await box.add("old", true);
        box.onCall(async place => {
          if (place === 1) await box.db.update(toolConnections).set({ config: { url: box.url("new") } }).where(eq(toolConnections.id, connectionId));
        });
        const turn = await box.turn();
        await expect.poll(turn.receipt).toMatchObject({ published: null, unavailable: "source:page_access_changed" });
        expect(box.calls).toEqual(["old"]);
        expect(await box.names()).toBe("");
      } finally { await box.close(); }
    }, 60_000);

    it("records the length and the checksum of what it read, not its text", async () => {
      const box = await start();
      try {
        await box.add("notes", true);
        const { runId, receipt } = await box.turn();
        await publishes({ receipt });
        const calls = await box.db.select().from(toolInvocations).where(eq(toolInvocations.runId, runId));
        expect(calls.map(call => call.upstreamToolName).sort()).toEqual(["get_page", "get_page_tree", "get_page_tree"]);
        for (const call of calls) expect(call).toMatchObject({ status: "succeeded", resultHash: expect.stringMatching(/^[a-f0-9]{64}$/),
          resultSummary: { summary: expect.stringMatching(/^\[not kept: the server read this for itself/) } });
        expect(calls.find(call => call.upstreamToolName === "get_page")!.resultSizeBytes).toBeGreaterThan(body("notes").length);
        const events = await box.db.select().from(toolCallEvents).where(eq(toolCallEvents.runId, runId));
        const activity = await box.db.select().from(activityLog).where(eq(activityLog.runId, runId));
        expect(events.length * activity.length).toBeGreaterThan(0);
        expect(JSON.stringify([calls, events, activity])).not.toContain("α page");
      } finally { await box.close(); }
    }, 60_000);

    it("clears an unrecorded sandbox of an agent without page tools", async () => {
      const box = await start();
      try {
        await box.seed();
        const turn = await box.turn();
        expect(turn.pages).toEqual([]);
        expect(turn.prompt).not.toContain(line);
        expect(await box.names()).toBe("");
      } finally { await box.close(); }
    }, 60_000);
  });

  describe.runIf(installed)("the step asks nobody", () => {
    const askFirst = (box: { db: Parameters<typeof getAssignedMcpGateway>[0]; companyId: string }, connectionId: string) => box.db.insert(toolPolicies)
      .values({ companyId: box.companyId, name: randomUUID(), policyType: "require_approval", priority: 1, selectors: { connectionId } });

    it("treats page tools that need a person's yes as absent", async () => {
      const box = await start();
      try {
        await askFirst(box, await box.add("notes", true));
        box.withhold();
        await box.seed();
        const turn = await box.turn();
        expect(turn.prompt).not.toContain(line);
        expect(turn.pages).toEqual([]);
        expect(await box.asked()).toEqual([]);
        expect(box.calls).toEqual([]);
      } finally { await box.close(); }
    }, 60_000);

    it("fails without a card when the rule or the app begins to ask while the pages are read", async () => {
      const box = await start();
      try {
        const connectionId = await box.add("notes", true);
        box.onCall(async () => ({ elicitation: { message: "Which notes?", requestedSchema: { type: "object", properties: { name: { type: "string" } } } } }));
        const question = await box.turn();
        // The turn itself went on and ended well: `turn` expects that of each run here.
        await expect.poll(question.receipt).toMatchObject({ published: null, unavailable: "source:elicitation_not_supported" });
        box.onCall(async place => { if (place === 2) await askFirst(box, connectionId); });
        const rule = await box.turn();
        await expect.poll(rule.receipt).toMatchObject({ published: null, unavailable: expect.stringMatching(/^source:(?!page_call_failed)[a-z_]*approval[a-z_]*$/) });
        expect(box.calls).toHaveLength(2);
        expect(await box.asked()).toEqual([]);
      } finally { await box.close(); }
    }, 90_000);
  });

  it("leaves the agent's own calls to ask, whatever they carry", async () => {
    const box = await start();
    try {
      const connectionId = await box.add("notes", true);
      const { db, companyId, agentId, issueId } = box, { runId, guidance } = await box.turn();
      await db.insert(toolPolicies).values({ companyId, name: randomUUID(), policyType: "require_approval", priority: 1, selectors: { connectionId } });
      await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, runId));
      box.calls.length = 0;
      const gateway = getAssignedMcpGateway(db), binding = { companyId, agentId, issueId, runId };
      const flag = { serverStep: true, runTarget: { serverStep: true } };
      const tools = createLiveAssignedMcpTools({ db, binding, gateway, deliveredInstructions: guidance, budget: { toolCatalog: undefined, reservedRunAttachBytes: 0 } });
      const { token } = await gateway.createSession({ ...binding, ttlMs: 60_000 });
      const app = express().use(express.json()).use(toolGatewayRoutes(db, gateway));
      try {
        const found = await tools.execute({ tool: SEARCH_TOOL, arguments: { query: "get_page" } } as never) as { tools: { name: string; ref: string }[] };
        const { name, ref } = found.tools.find(tool => tool.name.endsWith("get-page"))!;
        const call = (rest: object) => tools.execute({ tool: CALL_TOOL, arguments: { name, ref, ...rest } } as never).catch(() => undefined);
        await call({ arguments: { page_id: "one" } }); // as every agent calls it
        expect(await box.asked()).toHaveLength(2); // the request and its card
        await call({ arguments: { page_id: "two", ...flag } });
        expect(await box.asked()).toHaveLength(4);
        await call({ arguments: { page_id: "three" }, ...flag });
        expect(await box.asked()).toHaveLength(4); // a call with unknown fields is no call
        await request(app).post("/tool-gateway/tools/call").set("x-paperclip-tool-gateway-token", token).set("x-paperclip-server-step", "true")
          .send({ tool: name, parameters: { page_id: "four", ...flag }, ...flag });
        expect(await box.asked()).toHaveLength(6);
        expect(box.calls).toEqual([]);
      } finally { tools.close?.(); }
    } finally { await box.close(); }
  }, 60_000);

  describe.runIf(installed)("a listing that does not finish", () => {
    it.each([["answers", false], ["does not answer", true]] as const)("leaves the pages alone on Stop when the sandbox %s", async (_, silent) => {
      const box = await start();
      try {
        await box.add("notes", true);
        const generation = await publishes(await box.turn());
        const settled = box.published.length;
        const listing = holdListing(box);
        const pending = box.send({ pack: box.packA, reply: "Hello", expectFailure: true });
        await listing.entered;
        box.silence(silent);
        await box.stopCurrent();
        const { result } = await pending;
        listing.release();
        box.silence(false);
        expect(result?.exitCode).not.toBe(0);
        expect((await box.driverLog()).filter(entry => entry.event === "turn/start")).toHaveLength(1);
        expect(box.published.slice(settled)).toEqual([]);
        expect(await box.isolated()).toEqual([]);
        const next = await box.turn();
        expect(next.pages).toEqual(["notes--kp-notes.md"]);
        expect(next.prompt).toContain(line);
        expect(await publishes(next)).toBe(generation);
      } finally { await box.close(); }
    }, 120_000);

    it.each(["reaches", "does not reach"])("begins no turn on a Stop that %s the Runner's open session", async delivery => {
      const box = await start();
      const opened = vi.spyOn(HarnessDriverBackend.prototype, "openSession");
      try {
        await box.add("notes", true);
        await publishes(await box.turn());
        const settled = box.published.length, sessions = () => box.logs.filter(entry => entry.includes("state=authenticated")).length;
        // With an address for attachments the session opens beside the listing instead of after it.
        vi.stubEnv("PAPERCLIP_PUBLIC_URL", "https://paperclip.invalid");
        vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
        const before = sessions(), listing = holdListing(box);
        const pending = box.send({ pack: box.packA, reply: "Hello", expectFailure: true });
        await listing.entered;
        await expect.poll(sessions, { timeout: 2000 }).toBeGreaterThan(before);
        if (delivery === "reaches") await box.stopCurrent();
        else {
          for (const { value } of opened.mock.results) (await value).cancel = () => { throw new Error("not delivered"); };
          await expect(box.stopCurrent()).rejects.toThrow("not delivered");
        }
        const { result } = await pending;
        listing.release();
        expect(result?.exitCode).not.toBe(0);
        expect((await box.driverLog()).filter(entry => entry.event === "turn/start")).toHaveLength(1);
        expect(box.published.slice(settled)).toEqual([]);
        expect(await box.names()).toBe("notes--kp-notes.md:444");
      } finally {
        opened.mockRestore();
        await box.close();
      }
    }, 60_000);

    it.each(["live", "fixed"] as const)("leaves nothing behind when the %s run ends while its pages are read", async apps => {
      const box = await start(apps);
      try {
        await box.add("notes", true);
        const shortTurn = async () => { // the memory server's first answer comes when the run is over
          const over = gate(), first = box.calls.length + 1;
          box.onCall(place => place === first ? over.promise : Promise.resolve());
          const turn = await box.turn(undefined, "short");
          await expect.poll(() => box.calls.length).toBe(first);
          over.resolve();
          return { turn, first };
        };
        const empty = await shortTurn();
        await expect.poll(empty.turn.receipt, { timeout: 10_000 }).toMatchObject({ published: null, unavailable: "source:run_ended" });
        expect(box.calls).toHaveLength(empty.first);
        expect(await box.names()).toBe("");
        expect(box.published).not.toContain("stage");
        expect(await box.isolated()).toEqual([]);
        const filled = await box.turn();
        const generation = await publishes(filled);
        expect(await box.names()).toBe("notes--kp-notes.md:444");
        // The same with a folder that is there: it stays, and the next turn finds it.
        const kept = await shortTurn();
        expect(kept.turn.pages).toEqual(["notes--kp-notes.md"]);
        await publishes(kept.turn);
        const next = await box.turn();
        expect(next.pages).toEqual(["notes--kp-notes.md"]);
        expect(await publishes(next)).toBe(generation);
        expect(await box.isolated()).toEqual([]);
      } finally { await box.close(); }
    }, 120_000);

    it("clears the pages and does not mention them when the listing is too late", async () => {
      const box = await start();
      try {
        await box.add("notes", true);
        await publishes(await box.turn());
        const listing = holdListing(box);
        const late = await box.turn();
        listing.release();
        expect(late.pages).toEqual([]);
        expect(late.prompt).not.toContain(line);
        await expect.poll(late.receipt).toMatchObject({ published: null, unavailable: "gateway_unavailable" });
        await publishes(await box.turn());
        expect(await box.names()).toBe("notes--kp-notes.md:444");
      } finally { await box.close(); }
    }, 120_000);

    it("neither waits for nor fills the agents' own search line", async () => {
      const box = await start();
      try {
        await box.add("notes", true);
        const gateway = getAssignedMcpGateway(box.db), resolve = gateway.resolveRunTools;
        const fill = () => {
          const { promise, resolve: empty } = gate();
          const jobs = Array.from({ length: 34 }, () => toolDiscoveryScheduler.run(() => promise).catch(() => undefined));
          return async () => { empty(); await Promise.all(jobs); };
        };
        gateway.resolveRunTools = async input => { // the step's listing is the first that asks for exactly its two tools
          if (input.catalogEntryIds.length !== 2) return resolve(input);
          gateway.resolveRunTools = resolve;
          const empty = fill();
          try { return await resolve(input); } finally { await empty(); }
        };
        let empty: (() => Promise<void>) | undefined;
        box.onCall(async place => { if (place === 1) empty = fill(); });
        const turn = await box.turn();
        await expect.poll(turn.receipt).toBeTruthy();
        await empty?.();
        expect(turn.prompt).toContain(line);
        await publishes(turn);
      } finally { await box.close(); }
    }, 60_000);
  });
});
