#!/usr/bin/env node
// The external CLI. Send the answer with the real run's credentials.
import { existsSync, watch } from "node:fs";
import { dirname } from "node:path";

if (process.argv.includes("--version")) {
  console.log("2.1.0");
  process.exit(0);
}
for await (const _chunk of process.stdin) { /* consume the prompt */ }
const { PAPERCLIP_API_URL, PAPERCLIP_TASK_ID, PAPERCLIP_API_KEY, PAPERCLIP_RUN_ID } = process.env;
const url = `${PAPERCLIP_API_URL}/api/issues/${PAPERCLIP_TASK_ID}`;
const headers = {
  Authorization: `Bearer ${PAPERCLIP_API_KEY}`,
  "X-Paperclip-Run-Id": PAPERCLIP_RUN_ID,
  "Content-Type": "application/json",
};
const task = await fetch(url, { headers });
if (!task.ok) throw new Error(`Read: ${task.status}`);
const chat = Boolean((await task.json()).conversationAgentId);
if (chat && process.argv.includes("--answer-after")) {
  const gate = process.argv[process.argv.indexOf("--answer-after") + 1];
  await new Promise(resolve => {
    const watcher = watch(dirname(gate), check);
    function check() {
      if (existsSync(gate)) {
        watcher.close();
        resolve();
      }
    }
    check();
  });
}
const result = chat ? "The total is forty." : "The report is ready.";
const answer = await fetch(chat ? url + "/comments" : url, {
  headers, method: chat ? "POST" : "PATCH",
  body: JSON.stringify(chat ? { body: result } : { status: "done", comment: result }),
});
if (!answer.ok) throw new Error(`Answer: ${answer.status}`);
console.log(JSON.stringify({ type: "result", subtype: "success", is_error: false, result }));
