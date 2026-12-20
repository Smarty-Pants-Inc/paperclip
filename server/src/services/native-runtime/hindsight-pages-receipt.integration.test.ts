import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environmentLeases, environments } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  HINDSIGHT_PAGES_LINE,
  prepareHindsightPagesTurnInput,
  type PagesGuestRunner,
} from "./hindsight-pages-controller.js";

// Publish through the real controller entry, with the real off-box record in Postgres, from a real MCP-shaped page
// tree. The publisher process is replaced only at the sandbox boundary (the add-on's pinned program is not in this
// repository); it answers the controller's own readback/stage/switch protocol and writes nothing outside the test.
function publisher(): PagesGuestRunner {
  let staged: { gen: string; pages: string[]; digests: Record<string, string> } | null = null;
  let selected = false;
  const readback = (epoch: number) => {
    const tree: Record<string, { type: string; mode: string; uid: number; gid: number; nlink: number; sha256?: string }> = {};
    if (staged) {
      const mode = selected ? "0o444" : "0o400";
      tree[`${staged.gen}/STATUS`] = { type: "f", mode, uid: 0, gid: 0, nlink: 1 };
      for (const path of staged.pages) {
        tree[`${staged.gen}/pages/${path}`] = { type: "f", mode, uid: 0, gid: 0, nlink: 1, sha256: staged.digests[path] };
      }
    }
    return {
      base: { mode: "0o711", uid: 0, gid: 0 }, epoch, selector: selected && staged ? staged.gen : null,
      selector_token: "selector-token", home_link_ok: true, tree,
    };
  };
  return {
    async execute({ args, stdin }) {
      const mode = args[4];
      const epoch = Number(args[5]);
      let reply: Record<string, unknown> = { ok: true };
      if (mode === "retire") {
        staged = null;
        selected = false;
      } else if (mode === "stage") {
        const input = JSON.parse(stdin ?? "{}") as { pages?: Record<string, string> };
        const pages = Object.keys(input.pages ?? {}).sort();
        staged = { gen: String(args[6]), pages,
          digests: Object.fromEntries(pages.map(path => [path, createHash("sha256").update(input.pages![path]!).digest("hex")])) };
        selected = false;
      } else if (mode === "switch") {
        selected = true;
        reply = { ok: true, readback: readback(epoch) };
      } else if (mode === "cleanup") {
        reply = { ok: true };
      } else if (mode === "readback" || mode === "recover") {
        reply = { ok: true, readback: readback(epoch) };
      }
      return { exitCode: 0, stdout: `${JSON.stringify(reply)}\n`, stderr: "" };
    },
  };
}

type TreeNode = { kind: string; id: string; name: string; timestamp?: string; mental_model_id?: string | null;
  is_stale?: boolean; last_refresh_failed_at?: string | null; children?: TreeNode[] };

function treeWithFailuresField(mode: "absent" | "one-null"): { roots: TreeNode[] } {
  const page = (index: number, carriesKey: boolean): TreeNode => {
    const node: TreeNode = { kind: "page", id: `kp-k${index}`, name: `Kestrel rules ${index}`,
      timestamp: `2026-12-20T12:00:0${index}Z`, mental_model_id: "mm-k1", is_stale: false };
    if (carriesKey) node.last_refresh_failed_at = null;
    return node;
  };
  return { roots: [{ kind: "folder", id: "kf-t1", name: "Topic", children: [
    page(1, mode === "one-null"), page(2, false),
  ] }] };
}

type ReceiptEvent = { eventType: string; level?: string; message?: string; payload?: Record<string, unknown> };

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("the Hindsight Pages receipt is honest when the page tree cannot show failed refreshes", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let environmentId: string;

  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("hindsight-pages-receipt-");
    db = createDb(postgres.connectionString);
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pages receipt company", issuePrefix: `R${companyId.slice(0, 7)}` });
    [{ id: environmentId }] = await db.insert(environments).values({ name: `Pages receipt box ${companyId}`, driver: "sandbox" }).returning();
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await postgres?.cleanup();
  });

  async function publishReceipt(mode: "absent" | "one-null") {
    const box = `bx_${randomUUID().slice(0, 8)}`;
    const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "boat",
      providerLeaseId: box, status: "active" }).returning();
    const tree = treeWithFailuresField(mode);
    const gateway = {
      listToolsForNamedGateway: async () => [
        { name: "hindsight:get_knowledge_base_tree", connectionId: "hindsight", upstreamToolName: "get_knowledge_base_tree" },
        { name: "hindsight:get_knowledge_page", connectionId: "hindsight", upstreamToolName: "get_knowledge_page" },
      ],
      executeTool: async ({ tool, parameters }: { tool: string; parameters: Record<string, unknown> }) => {
        if (tool.endsWith("get_knowledge_base_tree")) return { status: "completed" as const, result: { structuredContent: tree } };
        if (tool.endsWith("get_knowledge_page")) {
          return { status: "completed" as const, result: { structuredContent: {
            markdown: `# Page ${String(parameters.page_id)}\nA failed validation returns 422.\n` } } };
        }
        throw new Error(`unexpected Hindsight tool ${tool}`);
      },
    };
    const events: ReceiptEvent[] = [];
    let recordReceipt!: (event: ReceiptEvent) => void;
    const receiptEvent = new Promise<ReceiptEvent>(resolve => { recordReceipt = resolve; });
    const line = await prepareHindsightPagesTurnInput({
      db, gateway: () => gateway, providerKind: "pi_rpc",
      target: { kind: "remote", transport: "sandbox", providerKey: "boat", environmentId, leaseId: lease!.id,
        sandboxLeaseAcquisition: { providerLeaseId: box }, runner: publisher() },
      binding: { companyId, agentId: `agent-${randomUUID().slice(0, 8)}`, runId: randomUUID() },
      assignedMcp: { url: "https://gateway.test/mcp/gateways/pages-gateway", token: "gateway-token" },
      onEvent: async event => {
        events.push(event as ReceiptEvent);
        if (event.eventType === "hindsight_pages.receipt") recordReceipt(event as ReceiptEvent);
      },
      log: { info() {}, warn() {} },
      providers: new Set(["boat"]),
      loadProgram: () => ({ text: "publisher-program", sha256: "a".repeat(64) }),
      afterFirstInput: Promise.resolve(),
    });
    expect(line).toBe(HINDSIGHT_PAGES_LINE);
    const event = await receiptEvent;
    return { event, receipt: event.payload ?? {}, events };
  }

  it("publishes a receipt that says refresh failures are not visible when no page node carries last_refresh_failed_at", async () => {
    const { receipt, event } = await publishReceipt("absent");
    expect(receipt.published).toMatch(/^gen-/);
    expect(receipt.refresh_failures_visible).toBe(false);
    expect(event.message).toContain("refresh failures not visible");
  }, 60_000);

  it("marks refresh failures visible when at least one page node carries the key, even with a null value", async () => {
    const { receipt, event } = await publishReceipt("one-null");
    expect(receipt.published).toMatch(/^gen-/);
    expect(receipt.refresh_failures_visible).toBe(true);
    expect(event.message).not.toContain("refresh failures not visible");
  }, 60_000);
});
