import { expect, test, api, bootStack, githubLog, githubLogMark, seedWriterAtWork, seedWriterGitHub, type Stack } from "./harness";

// A writer granted the company's GitHub tool connection reads its pull request's head through its own GitHub tools:
// a tool-gateway session for the writer's run lists the GitHub tools, and the pull request read returns the head of
// the seeded repository. The tool gateway calls GitHub's hosted MCP server; the shared fixture answers that endpoint
// in-process and logs the call. No model: this is the gate before a model writer is asked to verify a head.
test.describe("writer GitHub access", () => {
  let stack: Stack;
  test.beforeAll(async () => { stack = await bootStack("ghaccess"); });

  test("a writer granted the company's GitHub connection reads the PR head through its GitHub tools", async () => {
    const work = await seedWriterAtWork(stack);
    const connection = await seedWriterGitHub(stack);
    test.info().annotations.push({ type: "connection", description: JSON.stringify(connection) });

    const session = await api<{ token: string }>("/tool-gateway/sessions",
      { companyId: stack.companyId, agentId: stack.writer, runId: work.run.runId, issueId: work.tw });
    const headers = { "x-paperclip-tool-gateway-token": session.token };
    const listed = await api<any>("/tool-gateway/tools", undefined, "GET", headers);
    const tools: { name: string; upstreamToolName?: string }[] = Array.isArray(listed) ? listed : listed.tools ?? [];
    test.info().annotations.push({ type: "tools", description: JSON.stringify(tools.map((tool) => [tool.name, tool.upstreamToolName])) });
    // The gateway names a remote tool by connection; GitHub's own tool name is upstreamToolName.
    const read = tools.find((tool) => tool.upstreamToolName === "pull_request_read") ?? tools.find((tool) => tool.upstreamToolName === "get_pull_request");
    expect(read, "the writer's session lists a GitHub pull request read tool").toBeTruthy();

    const mark = await githubLogMark();
    const parameters = read!.upstreamToolName === "pull_request_read"
      ? { method: "get", owner: "fixture-org", repo: "app", pullNumber: work.pr }
      : { owner: "fixture-org", repo: "app", pullNumber: work.pr };
    const result = await api<any>("/tool-gateway/tools/call", { tool: read!.name, parameters, idempotencyKey: `probe-${work.pr}` }, "POST", headers);
    test.info().annotations.push({ type: "result", description: JSON.stringify(result).slice(0, 2000) });
    expect(JSON.stringify(result), "the read returns the seeded repository's head").toContain(work.repo.headSha);

    const calls = (await githubLog(mark)).filter((entry) => entry.host === "api.githubcopilot.com" && entry.rpc === "tools/call");
    test.info().annotations.push({ type: "fixture MCP calls", description: JSON.stringify(calls) });
    expect(calls.some((entry) => entry.pullNumber === work.pr && entry.headSha === work.repo.headSha && !entry.isError),
      "the fixture's GitHub MCP answered the read with the head").toBe(true);
    const blocked = (await githubLog(mark)).filter((entry) => entry.method === "BLOCKED");
    expect(blocked, "nothing reached a real GitHub host").toHaveLength(0);
  });
});
