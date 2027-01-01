// test-budget:allow-standalone-db: fork-only guard for what a run's saved events keep of the note about a person's sign-ins; the owning suite (paperclip-control-plane-port.test.ts) is an upstream file that fork cases may not extend
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import * as schema from "@paperclipai/db";
import type { PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { issueService } from "../issues.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { turnSignInNote } from "./turn-sign-in-note.js";

// What an agent reads or runs is often saved only up to a length, or from the middle on, so a copy of the note can end and begin
// anywhere. Whoever may read the run reads its saved events. The note comes from a real turn's rows, and every event goes through
// the real port into Postgres.
let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof schema.createDb>;
beforeAll(async () => {
  temporary = await startEmbeddedPostgresTestDatabase("sign-in-note-cut-off-");
  db = schema.createDb(temporary.connectionString);
}, 120_000);
afterAll(async () => { await temporary?.cleanup(); });

const KEPT = "[Paperclip note: which sign-ins this person's messages came through is not kept here.]";

it("leaves nothing of a person's sign-ins in a run's saved events, wherever a copy of the note is cut off", async () => {
  const companyId = randomUUID(), contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID(), person = "two-sign-ins";
  await db.insert(schema.companies).values({ id: companyId, name: "Two sign-ins", issuePrefix: "TSI" });
  await db.insert(schema.authUsers).values({ id: person, name: "Robin", email: "robin@example.invalid", emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(schema.companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "operator" });
  const [agent] = await db.insert(schema.agents).values({ companyId, name: "Robin's own agent", adapterType: "paperclip_runner", status: "running" }).returning();
  await db.insert(schema.userCompanyPreferences).values({ companyId, userId: person, primaryAgentId: agent!.id, primaryAgentInitialized: true });
  const [chat] = await db.insert(schema.issues).values({ companyId, title: "Chat", status: "in_progress", priority: "medium", visibility: "open", responsibleUserId: person,
    assigneeAgentId: agent!.id, conversationAgentId: agent!.id, conversationUserId: person, conversationState: "active" }).returning();
  await db.insert(schema.completionContracts).values({ id: contractId, companyId, issueId: chat!.id, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
    policyVersion: "v1", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: { revision: "v1", objective: "Chat", criteria: [{ id: "objective", requirement: "Answer" }] }, canonicalSha256: "contract", createdByActorType: "system", createdByActorId: "test" });
  const asked: string[] = [];
  for (const [device, signedInAt] of [["Safari on iPhone", "2026-12-21T06:00:00Z"], ["Chrome on macOS", "2026-12-22T17:45:59Z"]] as const) {
    asked.push((await issueService(db).addComment(chat!.id, "Which one?", { userId: person }, { authorType: "user", signIn: { kind: "browser", device, signedInAt: new Date(signedInAt) } })).id);
  }
  const [run] = await db.insert(schema.heartbeatRuns).values({ companyId, agentId: agent!.id, status: "running", runtimeMode: "native", scopeKind: "issue", issueId: chat!.id,
    nativeIssueId: chat!.id, nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: "contract",
    responsibleUserId: person, contextSnapshot: { issueId: chat!.id, wakeCommentIds: asked } }).returning();
  const identity = { companyId, agentId: agent!.id, issueId: chat!.id, runId: run!.id, sessionId };
  const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId, completionContractSha256: "contract", sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "control" });
  await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });

  const note = (await turnSignInNote(db, { companyId, runId: run!.id }))!;
  const heading = note.split("\n")[0]!;
  expect(note).toBe([heading, `- Chrome on macOS, since 2026-12-22 17:45:59 UTC: message ${asked[1]}`, `- Safari on iPhone, since 2026-12-21 06:00:00 UTC: message ${asked[0]}`].join("\n"));

  // The Runner's own mark where it cuts what a command printed, behind each possible end of the note: as it is, and as a line of a transcript has it.
  const MARK = "…[truncated]", printed: string[] = [], expected: (string | ((saved: string) => boolean))[] = [];
  const say = (output: string, saved: string | ((saved: string) => boolean)) => { printed.push(output); expected.push(saved); };
  for (const [text, dash] of [[note, "\n- "], [JSON.stringify(note).slice(1, -1), "\\n- "]] as const) {
    for (let end = heading.length; end <= text.length; end++) {
      const cut = text.slice(heading.length, end);
      // Up to the dash there is only the heading. Behind it there is only the fixed line, and as much of the next line's dash as was printed.
      const next = Array.from(dash, (_, less) => dash.slice(0, dash.length - less)).find(start => cut.endsWith(start)) ?? "";
      say(`it said: ${heading}${cut}${MARK}`, `it said: ${cut.length <= dash.length ? `${heading}${cut}` : `${KEPT}${next}`}${MARK}`);
    }
    // And a copy that lacks its front, as `tail -c` prints it or a window that moves along a long line: from each possible place on. Pi's driver can
    // put an exit code or its own mark before it, and `cut -c` cuts every line of a file. Once a line's device is gone, its time and ids stay: they could be anybody's.
    const others = ["exit code 1\n", "[REDACTED]", "***REDACTED***", '{"text":"', "another line\n"], head = `${heading}${dash.slice(0, -2)}`;
    const second = text.lastIndexOf("- "), named = [text.indexOf(", since 2"), text.lastIndexOf(", since 2")] as const;
    for (let start = 1; start < text.length; start++) for (const front of ["", others[start % others.length]!]) {
      const rest = text.slice(start);
      if (start >= named[1]) say(`${front}${rest}`, `${front}${rest}`);
      else if (start >= named[0]) say(`${front}${rest}`, `${front}${text.slice(start, Math.max(start, second))}${KEPT}`);
      // Before the fixed line there can still be a piece of our heading, which says nothing.
      else say(`${front}${rest}`, saved => saved.startsWith(front) && saved.endsWith(KEPT) && head.includes(saved.slice(front.length, -KEPT.length)));
    }
  }
  // Someone's own words: a similar line without our heading, a line of a log wherever it stands, and what stands behind a whole note.
  for (const own of ["- Safari on iPhone, since 2026-12-21", "- Chrome on macOS, since yesterday, UTC: message me", "Chrome on macOS, since 2026-12-21 06:00:00 UTC", "macOS, since yesterday UTC: message received",
    "since 2026-12-21 06:00:00 UTC: messages wait", `UTC: message ${asked[0]}`, `message ${asked[0]} not found`, `${asked[0]}, ${asked[1]}`, `It was sent 2026-12-21 10:11:12 UTC: message ${asked[0]}`,
    `- Netscape, since 2026-12-21 10:11:12 UTC: message ${asked[0]}`, `log\n2026-12-21 10:11:12 UTC: message ${asked[0]} delivered`, `${asked[0]}\n- Safari is nice`,
    ...["2026-12-21 10:11:12", "10:11:12", "10:11", "at 10:11"].flatMap(at => ["", "exit code 1\n", "log\n", '{"line":"', "[REDACTED]"].map(front => `${front}${at} UTC: message ${asked[0]} delivered`)),
    "---\n- Firefox, since 2023-01", "3\n- Chrome, since 2024 we ship it"]) say(own, own);
  for (const own of ["\n\n- Cats, and more", "\n\n- Safari is nice", "\n- Chrome, and others"]) say(`${note}${own}`, `${KEPT}${own}`);

  for (const [index, output] of printed.entries()) {
    await port.appendEvent({ schema: "paperclip.prp.event.v3", schemaVersion: 3, sourceEventId: `${runnerId}:${index + 1}`, sourceInstanceId: runnerId, sourceSeq: index + 1,
      sourceKind: "runner", runId: run!.id, normalizedSessionId: sessionId, turnId: "turn", itemId: `read-${index}`, eventType: "tool.execution.completed", priority: 1, emittedAt: new Date().toISOString(),
      payload: { schema: "paperclip.tool.execution.v1", executionId: `read-${index}`, transport: "process", operation: "read", name: "tail transcript.jsonl", target: null, namespace: null, readOnly: true,
        status: "completed", durationMs: 1, exitCode: 0, progress: null, output, outputBytes: output.length, outputTruncated: true, outputDigest: "sha256:0" } } as unknown as PrpEvent);
  }
  const rows = await db.select({ payload: schema.heartbeatRunEvents.payload }).from(schema.heartbeatRunEvents).where(eq(schema.heartbeatRunEvents.runId, run!.id)).orderBy(asc(schema.heartbeatRunEvents.seq));
  const saved = rows.map(row => (row.payload as { prpEvent: { payload: { output?: string } } }).prpEvent?.payload.output).filter(output => output !== undefined);
  expect(saved).toHaveLength(printed.length);
  const right = (output: string, want: (typeof expected)[number]) => typeof want === "string" ? output === want : want(output);
  const wrong = saved.flatMap((output, index) => right(output!, expected[index]!) ? [] : [{ printed: `${printed[index]!.slice(0, 60)} .. ${printed[index]!.slice(-60)}`, saved: output, expected: String(expected[index]) }]);
  expect(wrong.length, JSON.stringify(wrong.slice(0, 3), null, 1)).toBe(0);
}, 120_000);
