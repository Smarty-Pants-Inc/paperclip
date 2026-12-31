import { randomUUID } from "node:crypto";
import { expect, it, onTestFinished, vi } from "vitest";
import { githubBotToolsForSession } from "../../services/chat-github-tools.js";
import { redactEventPayload } from "../../redaction.js";
import { validateToolContent } from "../../services/tool-content-guards.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Fork: a patch gets the mask of every other tool result. A file that a reviewer reads shows the author's code as written; only keys are
// masked in it, and the answer says where. The gateway, its checks and the review service are the real ones; only GitHub's answers are fixed.
const MARK = "***REDACTED***";
describeEmbeddedPostgres("chat channels: a reviewer reads patches that look like they hold secrets", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function call<T>(name: string, parameters: Record<string, unknown>, respond: (url: string) => Response | undefined) {
    const f = await reviews.toolReplyFixture("github:paperclipai/paperclip:418");
    f.setSupplementalProviderFetch(async (input) => {
      const url = String(input);
      if (url.endsWith("/pulls/418")) {
        return Response.json({ number: 418, title: "Review", body: "", state: "open", draft: false, base: { sha: "a".repeat(40), ref: "master" },
          head: { sha: "f".repeat(40) }, user: { id: 42, login: "octocat" }, labels: [] });
      }
      return respond(url);
    });
    vi.stubGlobal("fetch", f.providerFetch);
    onTestFinished(() => { vi.unstubAllGlobals(); });
    const gateway = createToolGatewayService(h.db);
    const tool = (await githubBotToolsForSession(h.db, f.session)).find((item) => item.upstreamToolName === name)!;
    const session = await gateway.createSession({ companyId: f.companyId, agentId: f.assignedAgentId, runId: f.run.id });
    const { result } = await gateway.executeTool({ sessionToken: session.token, tool: tool.name, idempotencyKey: randomUUID(), parameters }) as
      { result: { content: string; data: T } };
    expect(JSON.parse(result.content)).toEqual(result.data);
    return result.data;
  }

  async function read(patches: Record<string, string>) {
    const data = await call<{ items: Array<{ filename: string; patch: string }>; maskedByPaperclip?: { places: unknown; guidance: string } }>(
      "read_pull_request", { section: "files" }, (url) => url.includes("/pulls/418/files?")
        ? Response.json(Object.entries(patches).map(([filename, patch]) => ({ filename, status: "modified", patch }))) : undefined);
    return { data };
  }

  const code = [
    "@@ -1,2 +1,9 @@",
    "+  const res = await fetch(process.env.DESK_URL, {",
    "+    method: 'POST', headers: { authorization: 'Bearer ' + process.env.DESK_KEY, 'content-type': 'application/json' },",
    "+  });",
    '+  let token = "", id = 0;',
    "+  const password = await readPassword(user.secretId);",
    "+  DESK_TOKEN=$(desk login --print-token)",
    '   "apiKey": "set-by-the-installer",',
    "+  const db = `postgres://${user}:${password}@${host}/desk`;",
  ];
  // Put together here, so that no scanner takes this file for one that holds a key.
  const keys = { github: `ghp_${"a1B2".repeat(9)}` };

  it("masks a patch like every other tool result, and adds no note", async () => {
    const patch = [...code, `+  use("${keys.github}");`].join("\n");
    const { data } = await read({ "desk.ts": patch });
    expect(data.items[0]!.patch).toBe(redactEventPayload({ patch })!.patch);
    expect(data.items[0]!.patch).not.toContain(keys.github);
    expect(data).not.toHaveProperty("maskedByPaperclip");
  }, 60_000);

  it("hides keys in read_file, and leaves every other file as it is", async () => {
    const file = async (text: string) => call<{ content: string; maskedByPaperclip?: { lines: number[] } }>("read_file", { path: "desk.ts", revision: "head" },
      (url) => url.includes("/contents/desk.ts") ? Response.json({ encoding: "base64", content: Buffer.from(text).toString("base64"), sha: "b".repeat(40), size: text.length }) : undefined);
    const plain = await file(`${code.join("\n")}\n`);
    expect(Buffer.from(plain.content, "base64").toString()).toBe(`${code.join("\n")}\n`);
    expect(plain).not.toHaveProperty("maskedByPaperclip");
    const masked = await file(`a();\nsend("${keys.github}");\nb();\n`);
    expect(Buffer.from(masked.content, "base64").toString()).toBe(`a();\nsend("${MARK}");\nb();\n`);
    expect(masked.maskedByPaperclip!.lines).toEqual([2]);
  }, 60_000);

  it("the check for injected instructions reads exactly the text that the agent gets", async () => {
    const data = { items: [{ filename: "desk.ts", patch: code.join("\n") }] }, read: string[] = [];
    const result = await validateToolContent({ value: { content: JSON.stringify(data), data }, direction: "result", patches: true,
      classifier: async (content) => { read.push(content); return { status: "unavailable", reason: "disabled" }; } });
    expect(read).toHaveLength(1);
    expect(JSON.parse(read[0]!)).toEqual(result.value);
  });
});
