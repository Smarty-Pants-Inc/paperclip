// Ours: a deterministic agent for the Seen-card spec. Like agent-chat.mjs, every effect goes through the
// run-authenticated API, so the message and the card carry this run's id. It posts one chat message, then
// raises a Seen card in the same turn: an `ask_user_questions` card with one required single-select option.
const base = process.env.PAPERCLIP_API_URL;
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" };
async function api(path, method = "GET", body) {
  const response = await fetch(`${base}/api${path}`, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  const data = await response.json();
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${JSON.stringify(data)}`);
  return data;
}
const run = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const ctx = run.contextSnapshot;
// An answer that wakes the agent again (a legacy card) must not repeat the message: it reports once.
const earlier = await api(`/issues/${ctx.issueId}/comments?order=asc`);
if (earlier.some((c) => c.authorAgentId && c.body.startsWith("The weekly report"))) process.exit(0);
await api(`/issues/${ctx.issueId}/comments`, "POST", { body: "The weekly report is ready: three tasks finished, none blocked." });
// "two cards" in the person's message: the run raises two Seen cards after its one message.
const wake = earlier.find((c) => c.id === ctx.wakeCommentId);
const titles = /two cards/i.test(wake?.body ?? "") ? ["Weekly report", "Weekly report (2)"] : ["Weekly report"];
for (const [index, title] of titles.entries()) await api(`/issues/${ctx.issueId}/interactions`, "POST", {
  kind: "ask_user_questions",
  title,
  idempotencyKey: `seen:${process.env.PAPERCLIP_RUN_ID}:${index}`,
  continuationPolicy: "none",
  // "legacy" in the person's message: the card is sent in the older format, a `questions` list with no `questionSet`.
  payload: /legacy/i.test(wake?.body ?? "")
    ? { version: 1, questions: [{ id: "seen", prompt: "Mark the weekly report as seen", required: true, selectionMode: "single", allowOther: false, options: [{ id: "seen", label: "Seen" }] }] }
    : {
      version: 1,
      questionSet: {
        schema: "paperclip.question_set.v1",
        questions: [{ id: "seen", prompt: "Mark the weekly report as seen", required: true, answerMode: "single_select", options: [{ id: "seen", label: "Seen" }] }],
      },
    },
});
