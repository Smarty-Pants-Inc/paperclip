import { runAgyAccountCommand } from "../drivers/acpx/agy-sign-in.js";

// On SSH, resolve the OS account and its Google-installed CLI on that host.
const [osUser, agyPath] = process.argv.slice(2);
try {
  if (!osUser) throw new Error("Missing agy account");
  process.stdout.write(await runAgyAccountCommand(osUser, "usage", AbortSignal.timeout(15_000), agyPath));
} catch {
  process.exitCode = 1;
}
