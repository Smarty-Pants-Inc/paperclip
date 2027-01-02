// A connection pool plugin on the worker's own protocol: it takes the first account that it is offered, if there is one.
import { createInterface } from "node:readline";

const reply = (id, result) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\n");
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "initialize") reply(id, { ok: true, supportedMethods: ["routeAiConnection"] });
  else if (method === "health") reply(id, { status: "ok" });
  else if (method === "routeAiConnection") reply(id, params.candidates.length ? { kind: "selected", memberId: params.candidates[0].member.id } : { kind: "unavailable" });
  else if (method === "shutdown") { reply(id, {}); setImmediate(() => process.exit(0)); }
  else if (id !== undefined) reply(id, {});
});
