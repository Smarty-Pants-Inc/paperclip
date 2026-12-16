// Ours (fork-only): an OpenCode server that exits before it is healthy fails the start with an error that names how much it
// wrote on stderr, never what. Its stderr was redacted chunk by chunk, so a credential split across two stderr chunks escaped
// both the exact-value mask and the patterns, and reached the saved start error whole.
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { OpenCodeServerDriver } from "./opencode-server-driver.js";

const roots: string[] = [];
afterAll(async () => {
  await Promise.all(roots.map((root) => rm(root, { recursive: true, force: true })));
});

// Letters G-Z only, so no 6-byte piece of it can occur by chance in the error's other text.
const secret = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const pieces = (text: string) =>
  Array.from({ length: secret.length - 5 }, (_, at) => secret.slice(at, at + 6)).filter((piece) => text.includes(piece));

describe("OpenCode start errors", () => {
  it("name the stderr bytes and carry no stderr text, even a secret split across chunks", async () => {
    const root = await mkdtemp(join(tmpdir(), "paperclip-opencode-stderr-fork-"));
    const workspace = await mkdtemp(join(tmpdir(), "paperclip-opencode-stderr-fork-workspace-"));
    roots.push(root, workspace);
    const exiting = join(root, "exit-before-health.mjs");
    // Two writes 100 ms apart arrive as two stderr chunks; the secret straddles them.
    const first = `note=${secret.slice(0, 13)}`, second = `${secret.slice(13)}\n`;
    await writeFile(
      exiting,
      `#!/usr/bin/env node\nprocess.stderr.write(${JSON.stringify(first)});\n` +
        `setTimeout(() => { process.stderr.write(${JSON.stringify(second)}); setTimeout(() => process.exit(17), 100); }, 100);\n`,
      { mode: 0o755 },
    );
    const driver = new OpenCodeServerDriver({
      model: "paperclip/team/model-alias",
      runtimeDirectory: root,
      command: exiting,
      environment: {
        PATH: process.env.PATH,
        PAPERCLIP_AI_PROVIDER_KEY: secret,
        PAPERCLIP_AI_PROVIDER_URL: "https://gateway.example/v1",
      },
    });
    const error = await driver
      .openSession({ runId: "run-stderr-split", normalizedSessionId: "stderr-split", workingDirectory: workspace })
      .then(
        () => "provider unexpectedly started",
        (cause: unknown) => String(cause),
      );
    expect(error).toContain("provider_process_exited");
    expect(error).toContain("exitCode=17");
    expect({ leaked: pieces(error), stderrTail: error.includes("stderrTail") }).toEqual({ leaked: [], stderrTail: false });
    expect(error).toContain(`stderrBytes=${Buffer.byteLength(first) + Buffer.byteLength(second)}`);
  });
});
