import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";

import { afterAll, beforeAll, expect, it } from "vitest";

import { ACPX_SIDECAR_PROTOCOL_VERSION } from "../drivers/acpx/sidecar-protocol.js";
import { initializeRequest, SidecarProcess } from "../test-support/acpx-sidecar-process.js";

// The real sidecar process with the real provider runtime in it. Only the provider's program is a stand-in: it reports the
// commands that it runs, as a model wrote them, with made-up keys in them. The sidecar passes on a line to display for each.
const KEY = "made-up-key-4711", HEADER = "made-up-header-0815";
const COMMANDS = [
  `curl -H 'Authorization: Bearer ${KEY}' https://one.example.test/`,
  `export TOKEN=${KEY} && ./two`,
  `curl 'https://three.example.test/?token=${KEY}&x=1'`,
  `login --password top=x password=${KEY}`,
  `say use bearer ${KEY} now`,
  `printf 'api_key: ${KEY}'`,
  `curl -H 'Authorization: Basic ${KEY}' https://seven.example.test/`,
  `echo ${HEADER}`,
  // Hiding makes this one longer than a display text may be.
  `${"echo key=a ".repeat(400)}`.slice(0, 4_000),
];
const peer = `#!${process.execPath}
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login') process.exit(0);
const commands = ${JSON.stringify(COMMANDS)};
require('node:readline').createInterface({input: process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  const send = message => console.log(JSON.stringify({jsonrpc: '2.0', ...message}));
  if (method === 'initialize') send({id, result: {agentInfo: {name: 'Antigravity ACP Server', version: '1.6.0'},
    agentCapabilities: {_meta: {antigravity: {systemPrompt: {append: true}}}}}});
  if (method === 'session/new') send({id, result: {sessionId: 'made-up-session', models: {currentModelId: 'gemini-4-argon-medium'}}});
  if (method === 'session/prompt') {
    commands.forEach((command, index) => {
      const call = {toolCallId: 'call-' + index, title: 'Run a command', kind: 'execute', rawInput: {command, description: 'Step ' + index}};
      send({method: 'session/update', params: {sessionId: params.sessionId, update: {sessionUpdate: 'tool_call', status: 'in_progress', ...call}}});
      send({method: 'session/update', params: {sessionId: params.sessionId, update: {sessionUpdate: 'tool_call_update', status: 'completed', ...call,
        _meta: {terminal_exit: {exit_code: 2}}}}});
    });
    send({id, result: {stopReason: 'end_turn'}});
  }
});
`;

let root: string;
let sidecar: SidecarProcess;
beforeAll(() => {
  root = realpathSync(mkdtempSync(join(tmpdir(), "acpx-hides-keys-")));
  const home = join(root, "account"), path = join(home, "agy.cjs"), loader = join(root, "loader.mjs");
  for (const folder of ["account/.gemini/antigravity-cli", "account/.gemini/config", "runner", "workspace"]) mkdirSync(join(root, folder), { recursive: true });
  writeFileSync(join(home, ".gemini/antigravity-cli/settings.json"), '{"useG1Credits":false}');
  writeFileSync(join(home, ".gemini/config/config.json"), '{"userSettings":{"useAiCredits":false}}');
  writeFileSync(path, peer, { mode: 0o500 });
  // The account's home is looked up in the system; it must not be the real one.
  writeFileSync(loader, `import os from "node:os";
import { syncBuiltinESMExports } from "node:module";
const account = os.userInfo();
os.userInfo = () => ({ ...account, homedir: ${JSON.stringify(home)} });
syncBuiltinESMExports();
`);
  const names = ["PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER", "PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME", "PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH"];
  sidecar = new SidecarProcess({ loader, environment: {
    [names[0]!]: userInfo().username, [names[1]!]: home, [names[2]!]: path, OTEL_EXPORTER_OTLP_HEADERS: `x-api-key=${HEADER}`,
    PAPERCLIP_ACPX_CREDENTIAL_BINDING: JSON.stringify({ schema: "paperclip.acpx_credential_binding.v1", agent: "antigravity", sessionId: "hides-keys", names }),
  } });
});
afterAll(async () => {
  await sidecar.close();
  rmSync(root, { recursive: true, force: true });
});

it("passes on what a command did without the keys in it", async () => {
  const passedOn: Record<string, unknown>[] = [];
  const next = async (wanted: (frame: Record<string, unknown>) => boolean) => {
    const deadline = Date.now() + 30_000;
    for (;;) {
      const frame = await sidecar.next(() => true).catch((error: unknown) => { if (Date.now() > deadline) throw error; });
      if (!frame) continue;
      passedOn.push(frame);
      if (wanted(frame)) return frame;
    }
  };
  const send = async (id: number, command: string, params: object) => {
    sidecar.write({ protocolVersion: ACPX_SIDECAR_PROTOCOL_VERSION, id, command, params });
    expect(await next(frame => frame.id === id)).toMatchObject({ ok: true });
  };
  sidecar.write(initializeRequest(1, "antigravity", "gemini-4-argon-medium"));
  expect(await next(frame => frame.id === 1)).toMatchObject({ ok: true });
  await send(2, "session.open", { runtimeDirectory: join(root, "runner"), workingDirectory: join(root, "workspace"), normalizedSessionId: "hides-keys",
    agent: "antigravity", model: "gemini-4-argon-medium", permissionMode: "approve-all", permissionModePinned: false, providerPolicy: { readOnly: false },
    systemInstructions: "Follow instructions.", tools: [] });
  await send(3, "run.attach", { runId: "hides-keys-run", catalogRevision: 1, tools: [] });
  await send(4, "turn.start", { turnId: "turn-1", message: "Run them." });
  await next(frame => frame.eventType === "runtime.turn_terminal");

  const details = passedOn.flatMap(frame => {
    const payload = frame.payload as { toolDetail?: { subject?: string; description?: string; exitCode?: number } } | undefined;
    return payload?.toolDetail ? [payload.toolDetail] : [];
  });
  expect(details).toHaveLength(2 * COMMANDS.length);
  const shown = JSON.stringify(details) + sidecar.stderr();
  expect(shown.includes(KEY), "a key was passed on").toBe(false);
  expect(shown.includes(HEADER), "the run's own header was passed on").toBe(false);
  // The rest of each command is still there to read.
  for (const kept of ["https://one.example.test/", "./two", "https://three.example.test/", "https://seven.example.test/"])
    expect(details.some(detail => detail.subject?.includes(kept)), kept).toBe(true);
  expect(details).toContainEqual(expect.objectContaining({ description: "Step 8", exitCode: 2 }));
  // The Runner refuses a longer text, and the whole turn with it.
  expect(Math.max(...details.map(detail => Array.from(detail.subject ?? "").length))).toBe(4_000);
}, 90_000);
