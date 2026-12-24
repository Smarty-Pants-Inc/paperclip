// A plugin worker that repeats its settings in every refusal, as a provider's client does with a key it finds invalid.
// `config.refuse`: "start" refuses initialize, "exit" ends the process instead, and "replay" refuses every
// configChanged of a process that was started again. A company's settings with `refuse` are refused at once.
const { existsSync, writeFileSync } = require("node:fs");
const send = message => process.stdout.write(`${JSON.stringify(message)}\n`);
let config = {}, again = false;
require("node:readline").createInterface({ input: process.stdin, crlfDelay: Infinity }).on("line", line => {
  const message = JSON.parse(line);
  const answer = result => send({ jsonrpc: "2.0", id: message.id, result });
  const refuse = settings => send({ jsonrpc: "2.0", id: message.id, error: { code: settings.code ?? config.code ?? -32002,
    message: `invalid key ${settings.key}`, data: { request: { authorization: `Bearer ${settings.key}` } } } });
  if (message.method === "initialize") {
    config = message.params.config;
    if (config.refuse === "start") return refuse(config);
    if (config.refuse === "exit") process.exit(3);
    if (config.startedBefore) {
      again = existsSync(config.startedBefore);
      writeFileSync(config.startedBefore, "");
    }
    return answer({ ok: true, supportedMethods: ["configChanged", "health"] });
  }
  if (message.method === "configChanged") return again || message.params.config.refuse ? refuse(message.params.config) : answer({});
  if (message.method === "health") return answer({ status: "ok" });
  if (message.id !== undefined) answer({});
});
