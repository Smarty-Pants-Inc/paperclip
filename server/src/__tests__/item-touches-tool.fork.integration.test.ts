// Fork suite: how an agent on the native runner says what its card touches. The tool list that the server gives a run, and the
// calls that come back, over the real authority and the real interaction service on a real database. Pi reads the list anew for
// every process, so there the field is required; a program that may keep an older list is never refused without it.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issues, projects } from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { KINDS, NONE, touchesFixture, VALUES, WHY, type Kind, type TouchesWorld } from "./helpers/item-touches.fork.js";

describeEmbeddedPostgres("what an agent on the runner says its card touches (fork)", () => {
  const ctx = useEmbeddedPostgres("item-touches-tool-");
  const { app, world, task, atWork, asks, turn, tried, itemOf, row, records } = touchesFixture(ctx);

  /** X's native run on a task that P made, and the list and the calls as its program has them. */
  async function runOn(w: TouchesWorld, binding: { runProvider?: string; hireProvider?: string }) {
    const issueId = await task(w);
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: w.companyId, agentId: w.X, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      issueId, invocationSource: "assignment", triggerDetail: "system", responsibleUserId: w.P, startedAt: new Date(), contextSnapshot: { issueId } });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(ctx.db, { companyId: w.companyId, agentId: w.X, issueId, runId, ...binding });
    const tool = authority.definitions().find(({ name }) => name === "request_human_input") as { description: string;
      inputSchema: { required: string[]; properties: Record<string, { items?: { enum?: string[] } }> } };
    const call = async (input: Record<string, unknown>) => (await authority.execute({ tool: "request_human_input", callId: randomUUID(), arguments: {
      idempotencyKey: `ask-${randomUUID()}`, title: "For Pat", prompt: "Shall I go on?", continuationPolicy: "wake_assignee", addresseeUserId: w.P, ...input } }) as {
        interaction: { id: string; kind: Kind } }).interaction;
    return { issueId, tool, call };
  }
  /** The calls that the tool's own description shows, which agents copy. */
  const examples = (description: string) => [...description.matchAll(/\{"idempotencyKey".*?\}(?= [A-Z]|$)/g)].map(([text]) => JSON.parse(text) as Record<string, unknown>);

  it("the list: on Pi the field is required and stands in every example; for any other program it is there, but nobody is refused without it", async () => {
    const w = await world();
    const programs: Record<string, [Parameters<typeof runOn>[1], boolean]> = {
      "Pi": [{ runProvider: "pi_rpc", hireProvider: "pi_rpc" }, true],
      "Codex": [{ runProvider: "codex", hireProvider: "codex" }, false],
      "saved as Pi, but an account pool runs it on Codex": [{ runProvider: "codex", hireProvider: "pi_rpc" }, false],
      "Claude": [{ runProvider: "acpx" }, false],
      "not known": [{}, false],
    };
    for (const [name, [binding, required]] of Object.entries(programs)) {
      const { tool } = await runOn(w, binding);
      const shown = examples(tool.description);
      expect({ name, required: tool.inputSchema.required.includes("touches"), values: tool.inputSchema.properties.touches?.items?.enum,
        examples: shown.map(example => example.touches ?? null), says: tool.description.includes("Say in touches what saying yes to the card touches") })
        .toEqual({ name, required, values: [...VALUES, ...NONE], examples: shown.map(() => required ? NONE : null), says: true });
      expect(shown).toHaveLength(3);
      // It asks for the truth and never for a way around.
      expect(tool.description).not.toMatch(/send none_of_these/i);
    }
  }, 60_000);

  it.each(["pi_rpc", "codex"])("the calls on %s: a mark is saved as it is said; without one the card is made, and it is reserved", async runProvider => {
    const w = await world();
    const { issueId, call } = await runOn(w, { runProvider });
    const question = { interactionKind: "questions", payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1",
      questions: [{ id: "color", prompt: "Which color?", required: true, answerMode: "single_select", options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }] } } };
    const kinds: Array<[Record<string, unknown>, unknown]> = [
      [{ interactionKind: "confirmation", touches: ["access", "money"] }, ["money", "access"]],
      [{ interactionKind: "checkbox", payload: { options: [{ id: "one", label: "One" }] }, touches: NONE }, NONE],
      [{ ...question, touches: ["deleting"] }, ["deleting"]],
      [{ interactionKind: "item_verdicts", payload: { items: [{ id: "intro", label: "Intro" }], verdicts: ["approve", "reject"] }, touches: ["words_leaving_the_org"] }, ["words_leaving_the_org"]],
      [{ ...question }, null],
      // The confirmation of before is replaced by this one, as an agent's own drafts are.
      [{ interactionKind: "confirmation" }, null],
    ];
    const made: Array<Awaited<ReturnType<typeof call>>> = [];
    for (const [input, saved] of kinds) {
      const card = await call(input);
      expect([input.interactionKind, (await row(itemOf(card.kind, issueId, card.id))).touches]).toEqual([input.interactionKind, saved]);
      made.push(card);
    }
    // P's agent answers the one without a mark only with his words.
    const unmarked = itemOf("request_confirmation", issueId, made.at(-1)!.id);
    const sp = await turn(w);
    const plain = { touches: NONE, touchesReason: WHY };
    expect(await tried(sp.http, unmarked, plain)).toEqual([403, "own_words_required"]);
    expect(await tried(sp.http, unmarked, { ...plain, citedMessageId: sp.said })).toEqual([200, null]);
    expect(await records(unmarked)).toMatchObject([{ asker_touches: null, cited_comment_id: sp.said }]);
  }, 60_000);

  it("a value that is none of them makes no card, and suggested tasks and repository access keep none", async () => {
    const w = await world();
    const { issueId, call } = await runOn(w, { runProvider: "codex" });
    await expect(call({ interactionKind: "confirmation", touches: ["payment"] })).rejects.toThrow();
    await expect(call({ interactionKind: "confirmation", touches: ["money", "none_of_these"] })).rejects.toThrow();
    const suggested = await call({ interactionKind: "suggest_tasks", touches: ["money"], addresseeUserId: undefined, payload: { tasks: [{ clientKey: "one", title: "Buy the banner" }] } });
    const [project] = await ctx.db.insert(projects).values({ companyId: w.companyId, name: "Launch" }).returning();
    await ctx.db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, issueId));
    const repository = await call({ interactionKind: "project_git_authorization", touches: ["access"], payload: { projectId: project!.id } });
    for (const card of [suggested, repository]) expect((await row(itemOf(card.kind, issueId, card.id))).touches ?? null).toBeNull();
  }, 60_000);

  /** The MCP server's own tools over HTTP to the real routes, as `http`'s caller. */
  async function mcpTools(w: TouchesWorld, http: ReturnType<typeof app>) {
    const listening = createServer(http).listen(0, "127.0.0.1");
    await new Promise(resolve => listening.once("listening", resolve));
    const { createPaperclipMcpServer } = await import(new URL("../../../packages/mcp-server/src/index.ts", import.meta.url).href);
    const { tools } = createPaperclipMcpServer({ apiUrl: `http://127.0.0.1:${(listening.address() as AddressInfo).port}/api`, apiKey: "made-up", companyId: w.companyId,
      agentId: null, runId: null }, { enableInteractiveDecisionViews: true }) as { tools: Array<{ name: string; execute: (input: unknown) => Promise<{ content: Array<{ text: string }> }> }> };
    const call = async (name: string, input: Record<string, unknown>) => JSON.parse((await tools.find(tool => tool.name === name)!.execute(input)).content[0]!.text) as Record<string, any>;
    return { call, close: () => new Promise(resolve => listening.close(resolve)) };
  }

  it("the MCP server's tools: each of them sends the mark, and none asks without it; the answering tool sends what the agent says", async () => {
    const w = await world();
    const issueId = await task(w);
    const x = await atWork(w, w.X, issueId);
    const mcp = await mcpTools(w, x.http);
    const ask: Record<string, [Kind, Record<string, unknown>]> = {
      paperclipAskUserQuestions: ["ask_user_questions", { issueId, payload: KINDS.ask_user_questions.payload }],
      paperclipRequestConfirmation: ["request_confirmation", { issueId, payload: KINDS.request_confirmation.payload }],
      paperclipRequestCheckboxConfirmation: ["request_checkbox_confirmation", { issueId, payload: KINDS.request_checkbox_confirmation.payload }],
      paperclipRequestDecisionView: ["request_decision_view", { issueId, payload: KINDS.request_decision_view.payload }],
      paperclipCreateApproval: ["request_board_approval", { type: "request_board_approval", issueIds: [issueId], payload: KINDS.request_board_approval.payload }],
    };
    const outcomes: unknown[] = [];
    try {
      for (const [name, [kind, input]] of Object.entries(ask)) {
        const without = await mcp.call(name, input);
        const made = await mcp.call(name, { ...input, touches: ["money"] });
        outcomes.push([name, "id" in without, (await row(itemOf(kind, issueId, made.id))).touches]);
      }
    } finally { await mcp.close(); }
    expect(outcomes).toEqual(Object.keys(ask).map(name => [name, false, ["money"]]));

    const asked = await asks(w, "request_board_approval", { touches: ["money"] });
    const approval = itemOf("request_board_approval", asked.issueId, asked.res.body.id);
    const sp = await turn(w);
    const answering = await mcpTools(w, sp.http);
    try {
      expect(JSON.stringify(await answering.call("paperclipApprovalDecision", { approvalId: approval.id, action: "approve" }))).toContain("touches_required");
      expect(await answering.call("paperclipApprovalDecision", { approvalId: approval.id, action: "approve", touches: NONE, touchesReason: WHY, citedMessageId: sp.said }))
        .toMatchObject({ status: "approved" });
    } finally { await answering.close(); }
    expect(await records(approval)).toMatchObject([{ asker_touches: ["money"], touches: NONE, reason: WHY, cited_comment_id: sp.said }]);
  }, 60_000);
});
