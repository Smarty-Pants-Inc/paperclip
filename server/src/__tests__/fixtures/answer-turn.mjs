#!/usr/bin/env node
// The external CLI for the connection dispatch integration suite.
import { existsSync, watch } from "node:fs";
import { dirname } from "node:path";

for await (const _chunk of process.stdin) { /* read the prompt */ }
// A test can keep the turn at work until it opens the gate.
const gate = process.argv.includes("--gate") ? process.argv[process.argv.indexOf("--gate") + 1] : null;
if (gate) await new Promise(resolve => {
  const watcher = watch(dirname(gate), check);
  function check() { if (existsSync(gate)) { watcher.close(); resolve(); } }
  check();
});
// Finish the work through the board. A bare successful exit leaves an
// unfinished assignment and the server correctly schedules a repair turn.
const api = process.argv[process.argv.indexOf("--test-api") + 1];
const response = await fetch(`${api}/issues/${process.env.PAPERCLIP_TASK_ID}`, {
  method: "PATCH", headers: { "Content-Type": "application/json", "X-Test-Delivery": "answer" },
  body: JSON.stringify({ status: "done" }),
});
if (!response.ok) throw new Error(`Test completion returned ${response.status}`);
console.log(JSON.stringify({ type: "result", subtype: "success", is_error: false, result: "Ready" }));
