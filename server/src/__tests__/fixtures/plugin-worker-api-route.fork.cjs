// A small plug-in with one API route. It answers with the number of requests it has had, this one included.
const readline = require("node:readline");

const send = (message) => process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
let requests = 0;

readline.createInterface({ input: process.stdin, crlfDelay: Infinity }).on("line", (line) => {
  if (!line.trim()) return;
  const { id, method } = JSON.parse(line);
  if (method === "initialize") return send({ id, result: { ok: true, supportedMethods: ["handleApiRequest", "health"] } });
  if (method === "handleApiRequest") return send({ id, result: { status: 200, body: { requests: ++requests } } });
  if (method === "health") return send({ id, result: { status: "ok" } });
  if (method === "shutdown") {
    send({ id, result: null });
    return setImmediate(() => process.exit(0));
  }
  if (id !== undefined) send({ id, error: { code: -32601, message: `Unhandled method: ${method}` } });
});
