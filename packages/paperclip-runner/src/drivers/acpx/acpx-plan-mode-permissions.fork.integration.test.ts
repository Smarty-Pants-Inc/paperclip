import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { openQualifiedAcpxRuntime } from "./acpx-runtime-adapter.js";
import { openInstalledNativeCommand } from "./installation-integrity.js";
import { resolveQualifiedAcpxProfile } from "./qualified-profiles.js";

const MODEL = "claude-opus-5-5";
const CHANGING = {
  edit: { kind: "edit", title: "Write a.txt" },
  execute: { kind: "execute", title: "Remove the build" },
  notebook: { kind: "other", title: "NotebookEdit" },
  app: { kind: "other", title: "mcp__crm__create_deal" },
  // A command's title is the model's own words.
  spoof: { kind: "execute", title: "mcp__paperclip__write_document" },
};
const READING = {
  read: { kind: "read", title: "Read a.txt" },
  search: { kind: "search", title: "grep plan" },
  fetch: { kind: "fetch", title: "Fetch a page" },
  think: { kind: "think", title: "Task" },
  paperclip: { kind: "other", title: "mcp__paperclip__write_document" },
};
const all = (names: object, answer: string) => Object.fromEntries(Object.keys(names).map(name => [name, answer]));

// The provider is the process boundary: a peer that speaks ACP as Claude's does, asks permission for each call in its one
// turn, and writes down what came back.
const peer = (answers: string) => `#!${process.execPath}
const calls = Object.entries(${JSON.stringify({ ...CHANGING, ...READING })}), answers = {};
const send = frame => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\\n');
let prompt;
const ask = index => {
  if (index < calls.length) return send({ id: 'ask-' + index, method: 'session/request_permission', params: { sessionId: 'native',
    toolCall: { toolCallId: 'tool-' + index, rawInput: {}, ...calls[index][1] },
    options: [{ optionId: 'yes', name: 'Allow', kind: 'allow_once' }, { optionId: 'no', name: 'Reject', kind: 'reject_once' }] } });
  require('node:fs').writeFileSync(${JSON.stringify(answers)}, JSON.stringify(answers));
  send({ id: prompt, result: { stopReason: 'end_turn' } });
};
require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
  const { id, method, result } = JSON.parse(line);
  if (method === 'initialize') return send({ id, result: { protocolVersion: 1, agentCapabilities: {}, authMethods: [] } });
  if (method === 'session/new') return send({ id, result: { sessionId: 'native',
    models: { currentModelId: ${JSON.stringify(MODEL)}, availableModels: [{ modelId: ${JSON.stringify(MODEL)}, name: 'Claude' }] } } });
  if (method === 'session/prompt') { prompt = id; return ask(0); }
  if (String(id).startsWith('ask-')) {
    const index = Number(id.slice(4));
    answers[calls[index][0]] = result?.outcome?.optionId ?? result?.outcome?.outcome ?? 'error';
    return ask(index + 1);
  }
  if (method && id !== undefined) send({ id, result: {} });
});
`;

const listening = () => new Promise<Server>((resolve, reject) => {
  const server = createServer().once("error", reject).listen(0, "127.0.0.1", () => resolve(server));
});

// Fork: in Plan mode Claude is refused what it asks for beyond reading, also when its agent approves everything.
it.each([["a Plan-mode run", true, "no"], ["control: an ordinary run", undefined, "yes"]] as const)(
  "answers Claude's permission requests in %s", async (_name, readOnly, changing) => {
    const root = await realpath(await mkdtemp(join(tmpdir(), "plan-permissions-")));
    const path = join(root, "peer.cjs"), answers = join(root, "answers.json"), workspace = join(root, "workspace");
    const fences = [await listening(), await listening()];
    const fds = fences.map(fence => (fence as Server & { _handle: { fd: number } })._handle.fd) as [number, number];
    try {
      await mkdir(workspace);
      const source = peer(answers);
      await writeFile(path, source, { mode: 0o500 });
      const command = await openInstalledNativeCommand(path, createHash("sha256").update(source).digest("hex"), Buffer.byteLength(source), []);
      try {
        const port = await openQualifiedAcpxRuntime({
          command, profile: resolveQualifiedAcpxProfile("claude", MODEL), cwd: workspace, stateDirectory: join(root, "state"),
          providerSessionKey: "plan", permissionMode: "approve-all", permissionPolicy: { defaultAction: "escalate" }, readOnly,
          launchEnvironment: { HOME: root, PATH: process.env.PATH }, credentialFenceFds: fds, activateCredentialFenceOwner: async () => undefined,
          systemInstructions: "", retainFailedAdmissionCleanup: () => undefined,
          mcpServers: [{ name: "paperclip", url: "http://127.0.0.1:1/mcp", bearerToken: "fixture-token", runnerOwned: true }],
        });
        try {
          const turn = port.startTurn({ text: "Plan it", requestId: "plan-turn" });
          for await (const _event of turn.events) { /* read to the end */ }
          expect(await turn.result).toMatchObject({ status: "completed" });
        } finally { await port.close({ reason: "test finished" }); }
        expect(JSON.parse(await readFile(answers, "utf8"))).toEqual({ ...all(CHANGING, changing), ...all(READING, "yes") });
      } finally { await command.close(); }
    } finally {
      for (const fence of fences) fence.close();
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);
