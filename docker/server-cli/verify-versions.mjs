import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const { packages } = JSON.parse(readFileSync(new URL("package-lock.json", import.meta.url), "utf8"));
const commands = {
  claude: "@anthropic-ai/claude-code",
  codex: "@openai/codex",
  opencode: "opencode-ai",
  gemini: "@google/gemini-cli",
  kimi: "@moonshot-ai/kimi-code",
};

for (const [command, name] of Object.entries(commands)) {
  const { version } = packages[`node_modules/${name}`];
  const output = execFileSync(command, ["--version"], { encoding: "utf8", timeout: 30_000 }).trim();
  if (!output.split(/\s+/).includes(version)) {
    throw new Error(`${command}: expected ${version}, got ${output}`);
  }
  console.log(`${command}: ${output}`);
}
