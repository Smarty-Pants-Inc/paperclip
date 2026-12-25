// Supply the deployment's PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE and _SHA256 for the
// publication pass. Without the add-on, exercise the same run through its refusal.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { connectionGrants, toolApplications, toolCatalogEntries, toolConnectionInstalls,
  toolConnections, toolGatewaySessions, toolProfileBindings, toolProfiles } from "@paperclipai/db";
import { suite, usePiBox } from "../../__tests__/helpers/pi-remote-box.js";

const line = "Read-only Hindsight Pages: ~/hindsight-pages (also /opt/hindsight-pages/current); they may still be publishing early in a run.";
const installed = !!process.env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE;
const body = (bank: string) => bank + "α page\n".repeat(25_714);
const credential = /pcgt_[\da-f-]{36}\./;

suite("Hindsight Pages on a Pi sandbox", () => {
  const conversation = usePiBox();
  async function start(apps: "live" | "fixed" = "live") {
    const box = await conversation({ born: "baked", apps });
    const { db, agentId, companyId } = box;
    const previous = process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS;
    process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS = "test-container";
    const calls: string[] = [], beforeRead: string[] = [];
    const folder = "/home/user/hindsight-pages/pages";
    const read = async (...args: string[]) => (await box.runner.execute({ command: "/usr/bin/find",
      args: [folder, "-type", "f", ...args], timeoutMs: 5000 })).stdout;
    const names = () => read("-printf", "%f:%m");
    let fail = false, leaked = false;
    const server = createServer(async (req, res) => {
      if (req.method !== "POST") return void res.writeHead(204).end();
      let data = "";
      for await (const chunk of req) data += chunk;
      leaked ||= credential.test(data + JSON.stringify(req.headers));
      const { id, method, params } = JSON.parse(data);
      if (id === undefined) return void res.writeHead(202).end();
      const bank = req.url!.slice(1);
      const reply = (result: object) => res.writeHead(200, { "content-type": "application/json" })
        .end(JSON.stringify({ jsonrpc: "2.0", id, result }));
      if (method === "initialize") return void reply({ protocolVersion: "2025-03-26", capabilities: { tools: {} },
        serverInfo: { name: bank, version: "1" } });
      if (method !== "tools/call") return void res.writeHead(400).end();
      if (calls.length % 3 === 0) beforeRead.push(await names());
      calls.push(bank);
      const page = { kind: "page", id: "kp-" + bank, name: bank, timestamp: "1" };
      const value = params.name === "get_page_tree" ? { roots: [page] }
        : params.arguments.page_id === page.id ? { markdown: body(bank) } : {};
      reply({ content: [{ type: "text", text: JSON.stringify(value) }], isError: fail });
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: "all", name: "All", defaultAction: "allow" })
      .onConflictDoNothing().returning();
    if (profile) await db.insert(toolProfileBindings).values({ profileId: profile.id, companyId, targetType: "company", targetId: companyId });
    const add = async (bank: string, assign: boolean) => {
      const applicationId = randomUUID(), connectionId = randomUUID();
      await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: applicationId, name: bank + applicationId, type: "mcp_http" });
      await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: bank, uid: connectionId,
        transport: "mcp_remote", status: "active", enabled: true, credentialPolicy: "shared", healthStatus: "ok",
        agentInstructions: apps === "live" && assign ? { enabled: true, text: "Consult the published notes." } : null,
        config: { url: "http://127.0.0.1:" + (server.address() as AddressInfo).port + "/" + bank } });
      await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true });
      await db.insert(toolCatalogEntries).values(["get_page_tree", "get_page"].map(toolName => ({
        companyId, connectionId, applicationId, name: toolName, toolName, description: toolName, status: "active" as const,
        entryKind: "tool" as const, riskLevel: "read" as const, isReadOnly: true, isWrite: false, versionHash: randomUUID(),
        inputSchema: { type: "object", properties: { page_id: { type: "string" } } },
      })));
      // A company install is searchable, but not directly declared to the model.
      if (assign) await db.insert(toolConnectionInstalls).values({ companyId, connectionId,
        ...(apps === "fixed" ? { targetType: "agent" as const, targetId: agentId } : { targetType: "company" as const, targetId: companyId }) });
      return connectionId;
    };
    const turn = async () => {
      const { events, runId, profile } = await box.send({ pack: box.packA, reply: "Read the notes." });
      const inputs = (await box.driverLog()).filter(row => row.event === "turn/start");
      const prompt = inputs.at(-1)!.input!;
      const receipt = () => events.find(event => event.eventType === "hindsight_pages.receipt")?.payload;
      expect(leaked || credential.test(JSON.stringify([box.logs, events, inputs])) || box.credentialInCommand()).toBe(false);
      return { receipt, prompt, runId, guidance: profile.nativeExecutionInput.runtimeContext.connectionInstructions?.text };
    };
    const retired = async (id: string) => {
      await expect.poll(async () => {
        const sessions = await db.select({ revoked: toolGatewaySessions.revokedAt }).from(toolGatewaySessions)
          .where(eq(toolGatewaySessions.runId, id));
        return sessions.length > 0 && sessions.every(s => s.revoked);
      }).toBe(true);
    };
    const close = async () => {
      if (previous === undefined) delete process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS;
      else process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS = previous;
      server.closeAllConnections();
      server.close();
      await db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.companyId, companyId));
      await box.close();
    };
    return { ...box, close, turn, add, calls, beforeRead, names, retired, fail: () => { fail = true; },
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
      await box.add("other", false);
      const a = await box.turn();
      expect(a.prompt).not.toContain(line);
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
});
