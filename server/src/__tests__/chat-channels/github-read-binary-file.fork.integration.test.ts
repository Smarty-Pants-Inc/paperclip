import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents } from "@paperclipai/db";
import { githubBotToolsForSession } from "../../services/chat-github-tools.js";
import { buildPaperclipRuntimeMcpServers } from "../../services/heartbeat/run-preparation.js";
import { CALL_TOOL, createAssignedMcpTools, SEARCH_TOOL } from "../../services/native-runtime/assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "../../services/native-runtime/live-assigned-mcp-tools.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// The bytes of a binary file say nothing to a reviewing agent. As base64, carried twice in the result, they are often
// too large for one tool result. The gateway and the review service are the real ones; only GitHub's answers are fixed.
describeEmbeddedPostgres("chat channels: a reviewer reads a binary file of its pull request", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function reviewer(path: string, bytes: Buffer) {
    const f = await reviews.toolReplyFixture("github:paperclipai/paperclip:418");
    const sha = "f".repeat(40);
    f.setSupplementalProviderFetch(async (input) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) {
        return Response.json({ number: 418, title: "Review", body: "", state: "open", draft: false, base: { sha: "a".repeat(40), ref: "master" },
          head: { sha }, user: { id: 42, login: "octocat" }, labels: [] });
      }
      // GitHub breaks the base64 text of a file into lines.
      if (url.includes(`/contents/${path}?ref=${sha}`)) {
        return Response.json({ type: "file", encoding: "base64", size: bytes.length, sha: "c".repeat(40), content: bytes.toString("base64").replace(/(.{60})/g, "$1\n") });
      }
      return undefined;
    });
    vi.stubGlobal("fetch", f.providerFetch);
    onTestFinished(() => { vi.unstubAllGlobals(); });
    return { f, gateway: createToolGatewayService(h.db) };
  }

  async function read(path: string, bytes: Buffer) {
    const { f, gateway } = await reviewer(path, bytes);
    const tool = (await githubBotToolsForSession(h.db, f.session)).find((item) => item.upstreamToolName === "read_file")!;
    const session = await gateway.createSession({ companyId: f.companyId, agentId: f.assignedAgentId, runId: f.run.id });
    const { result } = await gateway.executeTool({ sessionToken: session.token, tool: tool.name, idempotencyKey: randomUUID(),
      parameters: { path, revision: "head" } }) as { result: { data: Record<string, unknown> } };
    return result;
  }

  it("says that the file is binary, and how large, instead of its bytes", async () => {
    const image = Buffer.concat([Buffer.from("\x89PNG\r\n\x1a\n\0\0\0\rIHDR", "latin1"), Buffer.alloc(314 * 1024 - 16, 0x9c)]);
    const result = await read("logo.png", image);
    expect(result.data).toEqual({ untrusted: true, path: "logo.png", encoding: "none", binary: true, content: "binary, 314 KB",
      sha: "c".repeat(40), size: 314 * 1024 });
    expect(JSON.stringify(result).length).toBeLessThan(1_000);
  }, 60_000);

  it("still returns a text file as GitHub sent it, also with letters beyond ASCII", async () => {
    const text = Buffer.from("export const greeting = \"Grüße, 世界\";\n".repeat(50));
    const { data } = await read("greeting.ts", text);
    expect(data).toMatchObject({ encoding: "base64", size: text.length });
    expect(data).not.toHaveProperty("binary");
    expect(Buffer.from(String(data.content), "base64").equals(text)).toBe(true);
  }, 60_000);

  it("sends the file once to a Runner's agent, and still as text to other clients of the gateway", async () => {
    const text = Buffer.from("export const total = 1 + 2;\n".repeat(2_000));
    const { f, gateway } = await reviewer("total.ts", text);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(() => { vi.unstubAllEnvs(); });
    const { companyId, agentId, issueId, runId } = f.session;
    await initializeRunIdentity(h.db, { companyId, runId, issueId, responsibleUserId: "owner-user",
      messageIds: [String(f.run.contextSnapshot?.wakeCommentId)], cause: "instruction" });
    const [agent] = await h.db.select().from(agents).where(eq(agents.id, agentId));
    const [server] = await buildPaperclipRuntimeMcpServers({ db: h.db, agent: agent!, runId });
    const assigned = await createAssignedMcpTools({ gateway, gatewayPublicId: new URL(server!.url).pathname.split("/").at(-1)!, bearerToken: server!.token });
    const tool = String(assigned.definitions().find((definition) => String(definition.name).includes("read_file"))!.name);
    const answer = await assigned.execute({ tool, arguments: { path: "total.ts", revision: "head" } }) as { content: string; data: { content: string } };
    expect(answer.content).toBe("The file is in data.content.");
    expect(Buffer.from(answer.data.content, "base64").equals(text)).toBe(true);
    // A run with live apps finds its tools by search.
    const live = createLiveAssignedMcpTools({ db: h.db, gateway, binding: { companyId, agentId, issueId, runId }, budget: { toolCatalog: undefined, reservedRunAttachBytes: 0 } });
    const found = await live.execute({ tool: SEARCH_TOOL, arguments: { query: "read_file" } }) as { tools: Array<{ name: string; ref: string }> };
    const { name, ref } = found.tools.find((item) => item.name.includes("read_file"))!;
    expect(await live.execute({ tool: CALL_TOOL, arguments: { name, ref, arguments: { path: "total.ts", revision: "head" } } })).toEqual(answer);
    // The same for what read_pull_request returns.
    const pull = String(assigned.definitions().find((definition) => String(definition.name).includes("read_pull_request"))!.name);
    expect(await assigned.execute({ tool: pull, arguments: { section: "metadata" } })).toMatchObject({ content: "The answer is in data.", data: { pull: { number: 418 } } });
    // The gateway's own MCP route gives its clients this text.
    const other = await read("total.ts", text) as unknown as { content: string; data: unknown };
    expect(JSON.parse(other.content)).toEqual(other.data);
  }, 60_000);
});
