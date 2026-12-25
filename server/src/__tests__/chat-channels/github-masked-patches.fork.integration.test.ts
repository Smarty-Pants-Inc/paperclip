import { randomUUID } from "node:crypto";
import { expect, it, onTestFinished, vi } from "vitest";
import { githubBotToolsForSession } from "../../services/chat-github-tools.js";
import { createRunSecretRedactionRegistry } from "../../services/run-secret-redaction.js";
import { validateToolContent } from "../../services/tool-content-guards.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// Fork: a reviewer judges the code it is shown, so a patch shows the author's code as written. Only keys are masked in it,
// and the secret values that Paperclip gave the run. The answer says where Paperclip masked. The gateway, its checks and
// the review service are the real ones; only GitHub's answers are fixed.
const MARK = "***REDACTED***";
describeEmbeddedPostgres("chat channels: a reviewer reads patches that look like they hold secrets", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function call<T>(name: string, parameters: Record<string, unknown>, respond: (url: string) => Response | undefined, registered: string[] = []) {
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
    if (registered.length) await createRunSecretRedactionRegistry(h.db).registerToolValues(f.companyId, f.run.id, registered);
    const gateway = createToolGatewayService(h.db);
    const tool = (await githubBotToolsForSession(h.db, f.session)).find((item) => item.upstreamToolName === name)!;
    const session = await gateway.createSession({ companyId: f.companyId, agentId: f.assignedAgentId, runId: f.run.id });
    const { result } = await gateway.executeTool({ sessionToken: session.token, tool: tool.name, idempotencyKey: randomUUID(), parameters }) as
      { result: { content: string; data: T } };
    expect(JSON.parse(result.content)).toEqual(result.data);
    return result.data;
  }

  async function read(patches: Record<string, string>, registered: string[] = []) {
    const data = await call<{ items: Array<{ filename: string; patch: string }>; maskedByPaperclip?: { places: unknown; guidance: string } }>(
      "read_pull_request", { section: "files" }, (url) => url.includes("/pulls/418/files?")
        ? Response.json(Object.entries(patches).map(([filename, patch]) => ({ filename, status: "modified", patch }))) : undefined, registered);
    return { data, patch: (name: string) => data.items.find((item) => item.filename === name)!.patch.split("\n") };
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
  const block = ["-----BEGIN PRIVATE KEY-----", `${"MIIEvQIBADANBgkqhkiG".repeat(3)}ab1/`, `${"9w0BAQEFAASCBKcwggSj".repeat(3)}cd2+`, "AgEAAoIBAQC7==", "-----END PRIVATE KEY-----"];

  it("hides the secret values that Paperclip gave this run, and private key blocks", async () => {
    const value = "plain-words-from-the-store", multi = "first line of it\nsecond line of it";
    const { data, patch } = await read({
      "desk.ts": ["@@ -1 +1,5 @@", ...code.slice(1, 3), `+  const x = "${value}";`, "+first line of it", "+second line of it"].join("\n"),
      "desk.pem": ["@@ -0,0 +1,5 @@", ...block.map((line) => `+${line}`), "+after the block"].join("\n"),
      "string.ts": ["@@ -0,0 +1,5 @@", ...block.map((line) => `+  "${line}\\n" +`), "+  after()"].join("\n"),
      "end.pem": ["@@ -3,3 +3,3 @@", ...block.slice(2).map((line) => ` ${line}`)].join("\n"),
      "one.env": `@@ -0,0 +1 @@\n+KEY="${block.join("\\n")}"`,
    }, [value, multi]);
    const shown = data.items.map((item) => item.patch).join("\n");
    for (const secret of [value, "first line of it", "second line of it", "MIIEvQIBADANBgkqhkiG", "9w0BAQEFAASCBKcwggSj", "AgEAAoIBAQC7"]) expect(shown).not.toContain(secret);
    expect(patch("desk.ts").slice(0, 3)).toEqual(["@@ -1 +1,5 @@", ...code.slice(1, 3)]);
    expect(patch("desk.pem").at(-1)).toBe("+after the block");
    expect(patch("string.ts").at(-1)).toBe("+  after()");
    expect(data.maskedByPaperclip!.places).toEqual([
      { filename: "desk.ts", patchLines: [4, 5, 6] }, { filename: "desk.pem", patchLines: [3, 4, 5] }, { filename: "string.ts", patchLines: [3, 4, 5] },
      { filename: "end.pem", patchLines: [2, 3] }, { filename: "one.env", patchLines: [2] }]);
  }, 60_000);

  it("shows the author's code as written, and adds no note", async () => {
    const own = `@@ -1 +1 @@\n+  expect(line).toBe("${MARK}");`;
    const { data, patch } = await read({ "desk.ts": code.join("\n"), "mask.test.ts": own });
    expect(patch("desk.ts")).toEqual(code);
    expect(patch("mask.test.ts").join("\n")).toBe(own);
    expect(data).not.toHaveProperty("maskedByPaperclip");
  }, 60_000);

  // Put together here, so that no scanner takes this file for one that holds a key.
  const keys = {
    github: `ghp_${"a1B2".repeat(9)}`, openai: `sk-${"proj-"}${"a1B2".repeat(8)}`, slack: `xoxb-${"1234567890-abcdef"}`, aws: `AKIA${"ABCD1234".repeat(2)}`,
    signed: `eyJhbGciOiJIUzI1NiJ9.${"eyJzdWIiOiIxIn0"}.${"c2lnbmF0dXJl"}`, bearer: `Bearer ${"Zx9Kq2Lm8Pw4".repeat(2)}`, npm: `npm_${"a1B2".repeat(8)}`,
  };

  it("hides keys, signed tokens and passwords in URLs, each in its line, and says where", async () => {
    const lines = ["@@ -1 +1,9 @@", ...Object.values(keys).map((key) => `+  use("${key}", token = next);`), "+  open('https://desk:hunter2@desk.example/a');", "+  done();"];
    const { data, patch } = await read({ "desk.ts": lines.join("\n") });
    const shown = patch("desk.ts");
    expect(shown).toHaveLength(lines.length);
    for (const key of Object.values(keys)) expect(shown.join("\n")).not.toContain(key.replace("Bearer ", ""));
    for (const line of shown.slice(1, 8)) expect(line).toMatch(/^\+ {2}use\("(?:Bearer )?\*\*\*REDACTED\*\*\*", token = next\);$/);
    expect(shown.slice(8)).toEqual([`+  open('https://desk:${MARK}@desk.example/a');`, "+  done();"]);
    expect(data.maskedByPaperclip).toEqual({ places: [{ filename: "desk.ts", patchLines: [2, 3, 4, 5, 6, 7, 8, 9] }],
      guidance: expect.stringContaining("Paperclip, not the author") });
  }, 60_000);

  it("hides the same keys in read_file, and leaves every other file as it is", async () => {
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
