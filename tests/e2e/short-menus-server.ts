import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer, type AddressInfo } from "node:net";
import path from "node:path";
import { expect, type APIRequestContext } from "@playwright/test";
import config from "./playwright-short-menus.config";

// The first account claims the server, once for every journey file that runs on it:
// whichever file comes first makes the account, the others sign in to it.
export const firstPerson = {
  email: "first@example.test",
  name: "Jo Reed",
  // The same for every file of one run, new in each run.
  password: createHash("sha256").update(process.env.PAPERCLIP_E2E_SERVER_CONFIG ?? "").digest("hex"),
};

export async function claimServer(request: APIRequestContext, origin: string) {
  const post = (route: string, data: object) => request.post(`${origin}/api/${route}`, { data, headers: { Origin: origin } });
  const created = await post("auth/sign-up/email", firstPerson);
  if (!created.ok()) {
    const signedIn = await post("auth/sign-in/email", firstPerson);
    expect(signedIn.ok(), `first account: sign-up ${created.status()}, sign-in ${signedIn.status()}`).toBe(true);
    return;
  }
  const claimed = await post("bootstrap/claim", {});
  expect(claimed.ok(), `claim the server: ${claimed.status()}`).toBe(true);
}

// The ordinary Playwright server owns the throwaway database. Restart a second
// real app against that database so the browser can keep its origin, signed-in
// session and open pages. No proxy, route replacement or change to the server.
export async function restartableApp(extraEnv: NodeJS.ProcessEnv = {}) {
  const server = Array.isArray(config.webServer) ? config.webServer[0]! : config.webServer!;
  const file = process.env.PAPERCLIP_E2E_SERVER_CONFIG!;
  const reservation = createServer().listen(0, "127.0.0.1");
  await once(reservation, "listening");
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  const origin = `http://127.0.0.1:${port}`;
  let stop: (() => Promise<void>) | undefined;
  // true hides what the config hides, false nothing; a key hides only that one.
  async function start(hidden: boolean | "navigation.advanced" | "navigation.advanced,company.secrets") {
    await stop?.();
    const settings = hidden === true ? server.env!.PAPERCLIP_HIDDEN_SETTINGS : hidden || "";
    const child = spawn(process.execPath, ["--import", "./server/node_modules/tsx/dist/loader.mjs", "server/src/index.ts"], {
      cwd: server.cwd,
      stdio: "ignore",
      env: {
        ...server.env, ...extraEnv, PORT: String(port), PAPERCLIP_API_URL: origin,
        PAPERCLIP_HOME: path.resolve(file, "../../.."), PAPERCLIP_CONFIG: file,
        PAPERCLIP_HIDDEN_SETTINGS: settings,
      },
    });
    const exited = once(child, "exit");
    stop = async () => {
      child.kill("SIGTERM");
      await exited;
      console.log(`Stopped app ${child.pid}`);
    };
    await expect.poll(async () => {
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok ? (await response.json()).hiddenSettings ?? [] : null;
    }, { timeout: 60_000, message: `App ${child.pid} ready with hidden settings: ${settings}` })
      .toEqual(settings ? settings.split(",") : []);
    console.log(`Started app ${child.pid} at ${origin}; hidden: ${settings || "neither"}`);
  }
  return { origin, start, close: () => stop?.() };
}
