// The Codex protocol fixture named by the arguments, with its turn held open until it is stopped. It takes no message in the middle of that turn.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

const [command, ...args] = process.argv.slice(2);
const provider = spawn(command, ["--hold-turn", ...args], { stdio: ["pipe", "inherit", "inherit"] });
provider.on("exit", code => process.exit(code ?? 0));
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method } = JSON.parse(line);
  if (method === "turn/steer") process.stdout.write(`${JSON.stringify({ id, error: { code: -32000, message: "this turn takes no message" } })}\n`);
  else provider.stdin.write(`${line}\n`);
}).on("close", () => provider.stdin.end());
