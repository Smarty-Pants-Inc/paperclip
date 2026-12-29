#!/usr/bin/env node
// The external CLI for the connection dispatch integration suite.
for await (const _chunk of process.stdin) { /* read the prompt */ }
// Finish the work through the board. A bare successful exit leaves an
// unfinished assignment and the server correctly schedules a repair turn.
const api = process.argv[process.argv.indexOf("--test-api") + 1];
const response = await fetch(`${api}/issues/${process.env.PAPERCLIP_TASK_ID}`, {
  method: "PATCH", headers: { "Content-Type": "application/json", "X-Test-Delivery": "answer" },
  body: JSON.stringify({ status: "done" }),
});
if (!response.ok) throw new Error(`Test completion returned ${response.status}`);
console.log(JSON.stringify({ type: "result", subtype: "success", is_error: false, result: "Ready" }));
