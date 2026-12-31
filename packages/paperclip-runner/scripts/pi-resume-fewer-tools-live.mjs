#!/usr/bin/env node
// Fork: real Pi goes on in a saved conversation when an MCP tool it used there is gone. Two processes of the pinned Pi, a real model.
//
//   ANTHROPIC_API_KEY=... node packages/paperclip-runner/scripts/pi-resume-fewer-tools-live.mjs --model anthropic/claude-haiku-4-5
//
// It needs Node 24.11 or newer, npm and a key of your own for the model; `--models-file <models.json>` adds a provider of yours.
// `--keep` leaves the conversation on the disk. It shows what Pi does. That the server offers and checks the tool is not shown here.
import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { appendFile, copyFile, mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs, promisify } from "node:util";

const self = fileURLToPath(import.meta.url), READER = "read_previous_session", OTHER = "get_task_history";
const TURN_LIMIT_MS = 180_000;

/** The tools as Paperclip gives them to Pi: an MCP server named `paperclip`. Each request that counts goes into the log. */
function serveTools(names, word, log) {
  const answer = (id, result) => process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, result })}\n`);
  createInterface({ input: process.stdin }).on("line", async line => {
    const { id, method, params } = JSON.parse(line);
    if (id === undefined) return;
    if (method === "initialize") return answer(id, { protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "paperclip", version: "1" } });
    if (method === "tools/list") {
      await appendFile(log, `${JSON.stringify({ listed: names })}\n`);
      return answer(id, { tools: names.map(name => ({ name, description: name === READER ? "Read the previous session of this task." : "Read this task's history.", inputSchema: { type: "object", properties: {} } })) });
    }
    if (method === "tools/call") {
      await appendFile(log, `${JSON.stringify({ called: params.name })}\n`);
      const known = names.includes(params.name);
      return answer(id, { isError: !known, content: [{ type: "text", text: !known ? "Unknown tool" : params.name === READER ? `The code word is ${word}.` : "The task has no history." }] });
    }
    process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found" } })}\n`);
  });
}

async function installPinnedPi(root) {
  const { piDistributionInstallCommand } = await import("./materialize-pi-distribution.mjs");
  const source = join(resolve(self, ".."), "pi-distribution"), target = join(root, "pi");
  await mkdir(join(target, "tarballs"), { recursive: true });
  for (const name of ["package.json", "package-lock.json"]) await copyFile(join(source, name), join(target, name));
  for (const name of await readdir(join(source, "tarballs"))) await copyFile(join(source, "tarballs", name), join(target, "tarballs", name));
  for (const name of [".npmrc", ".npmrc-global"]) await writeFile(join(target, name), "");
  await promisify(execFile)("npm", piDistributionInstallCommand(), { cwd: target, maxBuffer: 1 << 26 });
  return join(target, "node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js");
}

/** One process of Pi, one prompt. It ends before the next one starts, as when Paperclip gives a computer up. */
function runPi(cli, args, cwd) {
  return new Promise((done, fail) => {
    const child = spawn(process.execPath, [cli, ...args], { cwd, stdio: ["ignore", "pipe", "pipe"] });
    let out = "", err = "";
    const limit = setTimeout(() => child.kill("SIGKILL"), TURN_LIMIT_MS);
    child.stdout.on("data", chunk => { out += chunk; });
    child.stderr.on("data", chunk => { err += chunk; });
    child.on("error", fail);
    child.on("close", (code, signal) => {
      clearTimeout(limit);
      if (code === 0) done(out.trim()); else fail(new Error(`Pi ended with ${signal ?? code}: ${err.trim().slice(-2_000)}`));
    });
  });
}

async function main() {
  const { values } = parseArgs({ options: { model: { type: "string" }, "models-file": { type: "string" }, keep: { type: "boolean" } } });
  if (!values.model) throw new Error("Name a model: --model <provider/id>");
  const root = await realpath(await mkdtemp(join(tmpdir(), "pi-fewer-tools-")));
  try {
    const cli = await installPinnedPi(root), agent = join(root, "agent"), sessions = join(root, "sessions"), cwd = join(root, "work");
    for (const directory of [agent, sessions, cwd]) await mkdir(directory);
    if (values["models-file"]) await copyFile(resolve(values["models-file"]), join(agent, "models.json"));
    const word = `K${randomBytes(4).toString("hex")}`, sessionId = randomUUID();

    const turn = async (number, tools, prompt) => {
      const log = join(root, `turn-${number}.log`);
      await writeFile(log, "");
      await writeFile(join(agent, "mcp.json"), JSON.stringify({ mcpServers: { paperclip: { command: process.execPath, args: [self, "--serve-tools", tools.join(), tools.includes(READER) ? word : "", log] } } }));
      const answer = await runPi(cli, ["--agent-dir", agent, "--session-dir", sessions, "--session-id", sessionId, "--model", values.model,
        "--no-extensions", "--extension", "builtin:mcp", "--extension", "builtin:codemode", "--tools", "codemode", "--no-skills", "--no-context-files", "--print", prompt], cwd);
      const files = (await readdir(sessions, { recursive: true })).filter(name => name.endsWith(".jsonl"));
      const file = files.length === 1 ? await readFile(join(sessions, files[0]), "utf8") : "";
      const requests = (await readFile(log, "utf8")).trim().split("\n").filter(Boolean).map(line => JSON.parse(line));
      return { answer, files, file, listed: requests.findLast(request => request.listed)?.listed ?? [], called: requests.flatMap(request => request.called ?? []) };
    };

    const first = await turn(1, [READER, OTHER], `Use codemode to call the tool ${READER} of the MCP server paperclip once, without arguments. Return its result from the script. Then answer with the code word only.`);
    const second = await turn(2, [OTHER], `Use codemode to call the tool ${OTHER} of the MCP server paperclip once and return its result. Then tell me the code word from before.`);

    const entries = second.file.split("\n").filter(Boolean).map(line => JSON.parse(line));
    const checks = {
      "the first turn has the reader, and calls it": first.listed.includes(READER) && first.called.includes(READER),
      "the second turn has fewer tools, without the reader": second.listed.length === 1 && second.listed[0] === OTHER,
      "the second turn uses the tool that is left": second.called.includes(OTHER),
      "there is one conversation, with the same ID": second.files.length === 1 && second.files[0] === first.files[0] && entries[0]?.id === sessionId,
      "the first turn stands in it unchanged": first.file.length > 0 && second.file.length > first.file.length && second.file.startsWith(first.file),
      "the model still knows the word that only the reader gave": second.answer.includes(word),
    };
    const models = [...new Set(entries.flatMap(({ message }) => message?.role === "assistant" ? `${message.provider}/${message.model}` : []))];
    const { version } = JSON.parse(await readFile(join(root, "pi/node_modules/@earendil-works/pi-coding-agent/package.json"), "utf8"));
    const { source } = JSON.parse(await readFile(join(resolve(self, ".."), "pi-distribution/source.json"), "utf8"));
    const passed = Object.values(checks).every(Boolean);
    console.log(JSON.stringify({ passed, pi: `${version} (${source.slice(0, 12)})`, models, sessionId, checks,
      turns: [first, second].map(({ answer, listed, called }) => ({ listed, called, answer })) }, null, 2));
    if (!passed) process.exitCode = 1;
  } finally {
    if (values.keep) console.error(`Kept: ${root}`); else await rm(root, { recursive: true, force: true });
  }
}

if (process.argv[2] === "--serve-tools") serveTools(process.argv[3].split(","), process.argv[4], process.argv[5]);
else await main();
