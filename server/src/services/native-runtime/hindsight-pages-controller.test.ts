import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { HINDSIGHT_PAGES_LINE, prepareHindsightPagesTurnInput } from "./hindsight-pages-controller.js";

type LogEntry = { obj: Record<string, unknown>; msg: string };
type ReceiptEvent = {
  eventType: string;
  level?: "info" | "warn" | "error";
  message?: string;
  payload?: Record<string, unknown>;
};

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");
const waitFor = async (predicate: () => boolean, timeoutMs = 10_000) => {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error("timed out waiting for Hindsight Pages settlement");
    await new Promise(resolve => setTimeout(resolve, 5));
  }
};

describe("Hindsight Pages trust preset gate", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), environmentId = randomUUID();
  const lowTrustAgentId = randomUUID(), ordinaryAgentId = randomUUID();
  const providerKey = "sandbox-provider";
  const pageMarkdown = "# Organization memory\n\n- Publish only to entitled boxes.\n";

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-hindsight-pages-trust-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Hindsight Pages trust", issuePrefix: `H${companyId.slice(0, 7)}`, issueCounter: 1 });
    await db.insert(environments).values({ id: environmentId, name: `hindsight-pages-${environmentId.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(agents).values([
      {
        id: lowTrustAgentId, companyId, name: "Low-trust reviewer", adapterType: "paperclip_runner", status: "active",
        permissions: {
          trustPreset: "low_trust_review",
          authorizationPolicy: {
            trustPreset: "low_trust_review",
            trustBoundary: { mode: "low_trust_review", companyId, issueIds: [randomUUID()] },
          },
        },
      },
      {
        id: ordinaryAgentId, companyId, name: "Ordinary worker", adapterType: "paperclip_runner", status: "active",
        permissions: { trustPreset: "standard" },
      },
    ]);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  const runFixture = async (agentId: string) => {
    const leaseId = randomUUID(), box = `box-${randomUUID()}`, runId = randomUUID();
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, providerLeaseId: box, status: "active", metadata: {} });

    const logs: LogEntry[] = [];
    const events: ReceiptEvent[] = [];
    const gatewayCalls = { listTools: 0, tools: [] as string[] };
    let epoch = 0;
    let staged: { gen: string; pages: Record<string, string> } | null = null;
    let selected: { gen: string; pages: Record<string, string> } | null = null;
    const readback = (atEpoch: number) => {
      const active = selected ?? staged;
      const tree: Record<string, unknown> = {};
      if (active) {
        for (const [path, text] of Object.entries(active.pages)) {
          tree[`${active.gen}/pages/${path}`] = {
            type: "f", mode: selected ? "0o444" : "0o400", uid: 0, gid: 0, nlink: 1, sha256: sha256(text),
          };
        }
      }
      return {
        base: { mode: "0o711", uid: 0, gid: 0 }, epoch: atEpoch, selector: selected?.gen ?? null,
        selector_token: "selector-token-1", home_link_ok: true, tree,
      };
    };
    const runner = {
      async execute(input: { command: string; args: string[]; stdin?: string }) {
        const mode = input.args[4]!, args = input.args.slice(5);
        const reply = (value: unknown) => ({ exitCode: 0, stdout: JSON.stringify(value), stderr: "" });
        if (mode === "retire") { epoch = Number(args[1]); staged = null; selected = null; return reply({ ok: true }); }
        if (mode === "readback") return reply({ ok: true, readback: readback(Number(args[0])) });
        if (mode === "recover") { selected = null; return reply({ ok: true, readback: readback(Number(args[0])) }); }
        if (mode === "stage") {
          const payload = JSON.parse(input.stdin ?? "{}") as { pages: Record<string, string> };
          staged = { gen: args[1]!, pages: payload.pages };
          return reply({ ok: true });
        }
        if (mode === "switch") {
          if (staged?.gen === args[1]) selected = staged;
          staged = null;
          return reply({ ok: true, readback: readback(Number(args[0])) });
        }
        if (mode === "cleanup") return reply({ ok: true });
        return reply({ ok: false, error: "unknown_mode" });
      },
    };
    const gateway = {
      async listToolsForNamedGateway() {
        gatewayCalls.listTools += 1;
        return [
          { name: "hindsight:get_knowledge_base_tree", connectionId: "conn-1", upstreamToolName: "get_knowledge_base_tree" },
          { name: "hindsight:get_knowledge_page", connectionId: "conn-1", upstreamToolName: "get_knowledge_page" },
        ];
      },
      async executeTool(input: { tool: string }) {
        gatewayCalls.tools.push(input.tool);
        if (input.tool.endsWith("_tree")) {
          return {
            status: "completed",
            result: {
              structuredContent: {
                roots: [{
                  id: "kf-org1", kind: "folder", name: "Organization", children: [{
                    id: "kp-page1", kind: "page", name: "Memory", timestamp: "2026-12-20T00:00:00.000Z",
                    mental_model_id: "mm-1", children: [],
                  }],
                }],
              },
            },
          };
        }
        if (input.tool.endsWith("_page")) {
          return { status: "completed", result: { structuredContent: { markdown: pageMarkdown } } };
        }
        return { status: "failed", result: { isError: true } };
      },
    };
    const log = {
      info(obj: Record<string, unknown>, msg: string) { logs.push({ obj, msg }); },
      warn(obj: Record<string, unknown>, msg: string) { logs.push({ obj, msg }); },
    };
    const onEvent = async (event: ReceiptEvent) => { events.push(event); };
    let releaseFirstInput!: () => void;
    const afterFirstInput = new Promise<void>(resolve => { releaseFirstInput = resolve; });

    const call = () => prepareHindsightPagesTurnInput({
      db, gateway: () => gateway, providerKind: "pi_rpc",
      target: {
        kind: "remote", transport: "sandbox", providerKey, environmentId, leaseId,
        sandboxLeaseAcquisition: { providerLeaseId: box }, runner,
      },
      binding: { companyId, agentId, runId },
      assignedMcp: { url: "https://gateway.example/mcp/gateways/gw_test", token: "bearer-token" },
      onEvent, log,
      providers: new Set([providerKey]),
      loadProgram: () => ({ text: "stub-pages-program", sha256: "0".repeat(64) }),
      afterFirstInput,
    });
    const skipLog = () => logs.find(entry => entry.msg === "hindsight_pages.skipped" &&
      (entry.obj.hindsightPages as Record<string, unknown> | undefined)?.skipped === "trust_preset")?.obj.hindsightPages as
      Record<string, unknown> | undefined;
    const receipt = () => events.find(event => event.eventType === "hindsight_pages.receipt");
    const backgroundLog = () => logs.find(entry => entry.msg === "hindsight_pages.background");
    return {
      call, releaseFirstInput, skipLog, receipt, backgroundLog,
      gatewayCalls, events, logs,
    };
  };

  it("does not give a low_trust_review agent page tools or publish Pages", async () => {
    const fixture = await runFixture(lowTrustAgentId);
    const line = await fixture.call();
    fixture.releaseFirstInput();
    await waitFor(() => Boolean(fixture.skipLog()) || (Boolean(fixture.receipt()) && Boolean(fixture.backgroundLog())));

    expect({
      line,
      gatewayListCalls: fixture.gatewayCalls.listTools,
      gatewayToolCalls: fixture.gatewayCalls.tools,
      publishedReceipts: fixture.events
        .filter(event => event.eventType === "hindsight_pages.receipt")
        .map(event => event.payload?.published),
      skip: fixture.skipLog(),
    }).toEqual({
      line: null,
      gatewayListCalls: 0,
      gatewayToolCalls: [],
      publishedReceipts: [],
      skip: expect.objectContaining({ skipped: "trust_preset", preset: "low_trust_review" }),
    });
  });

  it("still publishes Pages for an ordinary standard agent (control)", async () => {
    const fixture = await runFixture(ordinaryAgentId);
    const line = await fixture.call();
    fixture.releaseFirstInput();
    await waitFor(() => Boolean(fixture.receipt()) && Boolean(fixture.backgroundLog()));

    expect(line).toBe(HINDSIGHT_PAGES_LINE);
    expect(fixture.skipLog()).toBeUndefined();
    expect(fixture.gatewayCalls.listTools).toBeGreaterThan(0);
    expect(fixture.gatewayCalls.tools).toEqual(expect.arrayContaining([
      "hindsight:get_knowledge_base_tree", "hindsight:get_knowledge_page",
    ]));
    const receipt = fixture.receipt();
    expect(receipt?.payload).toEqual(expect.objectContaining({
      published: expect.stringMatching(/^gen-/),
      unavailable: null,
      counts_as_7b_success: true,
    }));
  });
});
