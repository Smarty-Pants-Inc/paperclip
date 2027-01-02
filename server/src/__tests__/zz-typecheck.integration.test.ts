import { execFileSync } from "node:child_process";
import { it } from "vitest";

// Throwaway: the server's type check on a larger machine.
it("has no type error", () => {
  try { execFileSync("pnpm", ["--filter", "@paperclipai/server", "typecheck"], { cwd: new URL("../../..", import.meta.url).pathname, encoding: "utf8", maxBuffer: 1 << 28, stdio: ["ignore", "pipe", "pipe"] }); }
  catch (error) { const { stdout = "", stderr = "" } = error as { stdout?: string; stderr?: string }; throw new Error(`${stdout}\n${stderr}`.slice(-6000)); }
}, 1_500_000);
