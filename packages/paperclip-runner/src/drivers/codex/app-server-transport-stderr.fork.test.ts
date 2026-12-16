// Ours (fork-only): with stderrDiagnostics "byte_counts" (the Codex driver's process transport) the app-server transport reports
// each stderr line as its size, never its text. A credential split
// across two stderr writes (or simply not shaped like one) escaped the line-wise redaction, and these diagnostics are printed
// (cli/codex.ts) and kept by callers.
import { describe, expect, it } from "vitest";
import { ProcessCodexAppServerTransport } from "./app-server-transport.js";

// Letters G-Z only, so no 6-byte piece can occur by chance in a diagnostic's other text.
const secret = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const pieces = (text: string) =>
  Array.from({ length: secret.length - 5 }, (_, at) => secret.slice(at, at + 6)).filter((piece) => text.includes(piece));

describe("Codex app-server stderr diagnostics", () => {
  it("name each stderr line's bytes and carry none of its text", async () => {
    const first = `note=${secret.slice(0, 13)}`, second = `${secret.slice(13)}\n`;
    const diagnostics: string[] = [];
    const transport = new ProcessCodexAppServerTransport({
      command: process.execPath,
      args: ["-e", `process.stderr.write(${JSON.stringify(first)}); setTimeout(() => process.stderr.write(${JSON.stringify(second)}), 100); setInterval(() => {}, 1000)`],
      environment: { PATH: process.env.PATH },
      stderrDiagnostics: "byte_counts",
      onDiagnostic: (message) => { diagnostics.push(message); },
    });
    // The line ends with the second write; give the reader time to take it, then close.
    for (let waited = 0; waited < 3_000 && diagnostics.length === 0; waited += 50) await new Promise((resolve) => setTimeout(resolve, 50));
    await transport.close();
    const text = diagnostics.join("\n");
    expect(pieces(text)).toEqual([]);
    expect(text).toContain(`codex app-server stderr: ${Buffer.byteLength(first) + Buffer.byteLength(second) - 1} bytes withheld`);
  });
});
