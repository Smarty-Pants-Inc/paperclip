// Ours (fork-only): with stderrDiagnostics "byte_counts" (the app-server proxy and the native backend), OpenCode's stderr reaches
// onDiagnostic only as its size; and the restricted provider trace keeps only the size of each stderr chunk. Its stderr was
// redacted chunk by chunk, so a credential split across two chunks reached both whole.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { OpenCodeServerDriver } from "./opencode-server-driver.js";

const roots: string[] = [];
afterAll(async () => {
  await Promise.all(roots.map((root) => rm(root, { recursive: true, force: true })));
});

// Letters G-Z only, so no 6-byte piece of it can occur by chance in the other text.
const secret = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const pieces = (text: string) =>
  Array.from({ length: secret.length - 5 }, (_, at) => secret.slice(at, at + 6)).filter((piece) => text.includes(piece));

describe("OpenCode stderr in diagnostics and the provider trace", () => {
  it("is only its size, even for a secret split across chunks", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-opencode-diagnostics-fork-"));
    const workspace = await mkdtemp(join(tmpdir(), "paperclip-opencode-diagnostics-fork-workspace-"));
    roots.push(root, workspace);
    const tracePath = join(root, "provider-trace.ndjson");
    const exiting = join(root, "exit-before-health.mjs");
    const first = `note=${secret.slice(0, 13)}`, second = `${secret.slice(13)}\n`;
    await writeFile(
      exiting,
      `#!/usr/bin/env node\nprocess.stderr.write(${JSON.stringify(first)});\n` +
        `setTimeout(() => { process.stderr.write(${JSON.stringify(second)}); setTimeout(() => process.exit(17), 100); }, 100);\n`,
      { mode: 0o755 },
    );
    const diagnostics: string[] = [];
    const driver = new OpenCodeServerDriver({
      model: "paperclip/team/model-alias",
      runtimeDirectory: root,
      command: exiting,
      stderrDiagnostics: "byte_counts",
      onDiagnostic: (message) => { diagnostics.push(message); },
      environment: {
        PATH: process.env.PATH,
        PAPERCLIP_AI_PROVIDER_KEY: secret,
        PAPERCLIP_AI_PROVIDER_URL: "https://gateway.example/v1",
        PAPERCLIP_PROVIDER_TRACE_PATH: tracePath,
      },
    });
    await driver
      .openSession({ runId: "run-stderr-diagnostics", normalizedSessionId: "stderr-diagnostics", workingDirectory: workspace })
      .catch(() => undefined);
    const trace = await readFile(tracePath, "utf8").catch(() => "");
    const traceText = trace.split("\n").filter(Boolean).map((line) => {
      const entry = JSON.parse(line) as { rawBase64?: string };
      return entry.rawBase64 ? `${line}\n${Buffer.from(entry.rawBase64, "base64").toString("utf8")}` : line;
    }).join("\n");
    expect({ diagnostics: pieces(diagnostics.join("\n")), trace: pieces(traceText) }).toEqual({ diagnostics: [], trace: [] });
    expect(diagnostics.join("\n")).toMatch(/opencode stderr: \d+ bytes withheld/);
    expect(traceText).toMatch(/\[opencode stderr withheld: \d+ bytes\]/);
  });
});
