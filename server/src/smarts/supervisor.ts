// Starts, stops and restarts the documents' process (service/main.ts).
//
//   - It runs only while the switch "Smarts" is on, and only in a server that is
//     meant to run it: where several servers share one database,
//     PAPERCLIP_SMARTS_SERVICE=off says no in all but the one that serves pages.
//   - It gets a short list of settings, and none of the server's keys. What it
//     needs for its work, the database and the server's own address, goes over
//     their own channel.
//   - It may use 512 MB, and it ends first if the machine runs out.
import { type ChildProcess, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import type { DeploymentMode } from "@paperclipai/shared";
import { redactSensitiveText } from "../redaction.js";
import type { FromService, ToService } from "./messages.js";
import { kindOf } from "./service/kind-of.js";

export type SmartsState = "off" | "starting" | "ready" | "failed";
/** Where the process answers, and the proof that a request comes from this server. */
export type SmartsAddress = { port: number; secret: string };

const MEMORY_MB = 512;
/** The process saves and closes everything within 5 seconds of being told to stop; then it is ended. */
const STOP_MS = 5_000;
/** Whoever locks a document waits this long for its draft to be finished. */
const FINISH_MS = 3_000;
/** A little after the server that an agent runs in has had its time to save its version (versions.ts). */
const LEFT_BEHIND_MS = 10_500;
/** After it ended by itself: again after this long, then twice as long, up to the last. */
const AGAIN_MS = 1_000;
const AGAIN_MAX_MS = 30_000;
/** It has given up its right to write and only wants to begin anew. */
const BEGIN_ANEW = 75;
/** So many ends in a row without having been ready: "failed". It is still tried again. */
const FAILED_AFTER = 3;

type Log = { info(o: object, m: string): void; warn(o: object, m: string): void; error(o: object, m: string): void };

/** People sign in here. Without that, Paperclip takes any program on the machine for its owner, and there is nobody to ask about. */
export const hasSmartsPeople = (deploymentMode: DeploymentMode) => deploymentMode === "authenticated";

/** True in a server that is meant to run the documents' process, if the switch is on. */
export const runsSmartsHere = (deploymentMode: DeploymentMode, env: NodeJS.ProcessEnv = process.env) =>
  hasSmartsPeople(deploymentMode) && env.PAPERCLIP_SMARTS_SERVICE?.trim().toLowerCase() !== "off";

/** node-postgres reads "sslmode=require" more strictly than the server's own driver does. */
export function databaseUrlForService(url: string): string {
  return /[?&]sslmode=/.test(url) && !/[?&]uselibpqcompat=/.test(url) ? `${url}&uselibpqcompat=true` : url;
}

export function createSmartsSupervisor(input: { databaseUrl: string; listenUrl: string; paperclipUrl: () => string; isOn: () => Promise<boolean>; log: Log }) {
  const { log } = input;
  let child: ChildProcess | null = null;
  let address: SmartsAddress | null = null;
  let state: SmartsState = "off";
  let wanted = false;
  let ended = false;
  let failures = 0;
  let again: NodeJS.Timeout | null = null;
  let turn: Promise<void> = Promise.resolve();
  let saveVersions: () => Promise<void> = async () => undefined;
  let leftBehind: NodeJS.Timeout | null = null;
  /** Once, after the newest: then every version of an agent's that isn't saved by now was left behind. */
  const saveLeftBehind = () => {
    if (leftBehind) clearTimeout(leftBehind);
    leftBehind = setTimeout(() => void saveVersions(), LEFT_BEHIND_MS);
    leftBehind.unref();
  };
  const asked = new Map<number, (never: boolean) => void>();
  let lastAsked = 0;

  function launch() {
    if (child || ended || !wanted) return;
    if (again) clearTimeout(again);
    again = null;
    if (state !== "failed") state = "starting";
    let paperclipUrl: string;
    try {
      paperclipUrl = input.paperclipUrl();
    } catch (err) {
      return log.warn({ err }, "this server no longer listens, so Smarts are not started");
    }
    const secret = randomBytes(32).toString("hex");
    const entry = fileURLToPath(new URL(import.meta.url.endsWith(".ts") ? "./service/main.ts" : "./service/main.js", import.meta.url));
    // Never process.env: it holds the server's keys.
    const started = spawn(process.execPath, [entry], {
      stdio: ["ignore", "pipe", "pipe", "ipc"],
      env: {
        PATH: process.env.PATH ?? "",
        TZ: process.env.TZ ?? "UTC",
        NODE_ENV: process.env.NODE_ENV ?? "production",
        ...(process.env.NODE_EXTRA_CA_CERTS ? { NODE_EXTRA_CA_CERTS: process.env.NODE_EXTRA_CA_CERTS } : {}),
        SMARTS_MEMORY_MB: String(MEMORY_MB),
        // glibc keeps freed buffers for itself, up to tens of MB. These make it give large ones back at once.
        MALLOC_ARENA_MAX: "2",
        MALLOC_MMAP_THRESHOLD_: "262144",
        MALLOC_TRIM_THRESHOLD_: "262144",
      },
    });
    child = started;
    let ready = false;
    createInterface({ input: started.stdout! }).on("line", (line) => log.info({ process: "smarts" }, redactSensitiveText(line)));
    createInterface({ input: started.stderr! }).on("line", (line) => log.warn({ process: "smarts" }, redactSensitiveText(line)));
    started.on("message", (msg: FromService) => {
      if (child !== started) return;
      if (msg.t === "listening") address = { port: msg.port, secret };
      if (msg.t === "version" || msg.t === "ready") void saveVersions();
      if (msg.t === "agent-version" || msg.t === "ready") saveLeftBehind();
      if (msg.t === "finished") asked.get(msg.id)?.(msg.never);
      if (msg.t === "failed") log.error({ why: msg.why }, "Smarts could not start");
      if (msg.t !== "ready") return;
      ready = true;
      failures = 0;
      state = "ready";
      log.info({ pid: started.pid }, "Smarts are ready");
    });
    let over = false;
    const end = (code: number | null, signal: string | null) => {
      if (over) return;
      over = true;
      if (child === started) {
        child = null;
        address = null;
        for (const go of asked.values()) go(false);
      }
      if (ended || !wanted) return;
      failures = ready ? 0 : failures + 1;
      state = failures >= FAILED_AFTER ? "failed" : "starting";
      const wait = code === BEGIN_ANEW ? 0 : Math.min(AGAIN_MAX_MS, AGAIN_MS * 2 ** Math.max(0, failures - 1));
      log.warn({ code, signal, wait }, "the documents' process ended; it is started again");
      again = setTimeout(launch, wait);
    };
    started.on("exit", end);
    started.on("error", (err) => {
      log.error({ err }, "the documents' process did not start");
      if (started.pid === undefined) end(null, null);
    });
    const msg: ToService = { t: "start", databaseUrl: databaseUrlForService(input.databaseUrl), listenUrl: databaseUrlForService(input.listenUrl), paperclipUrl, secret };
    started.send(msg, () => undefined);
  }

  async function shut(msg: ToService) {
    if (again) clearTimeout(again);
    again = null;
    const running = child;
    if (!running) return;
    await new Promise<void>((resolve) => {
      const hard = setTimeout(() => running.kill("SIGKILL"), STOP_MS);
      running.once("exit", () => {
        clearTimeout(hard);
        resolve();
      });
      if (running.connected) running.send(msg, () => undefined);
      else running.kill("SIGTERM");
    });
  }

  /** Reads the switch and does what it says. One after the other: a switch turned twice ends where it was left. */
  function look(): Promise<void> {
    turn = turn.then(async () => {
      if (ended) return;
      const on = await input.isOn();
      if (on === wanted) return;
      wanted = on;
      if (on) return launch();
      // At once: it takes nobody any more, however long it needs for its last saves.
      state = "off";
      failures = 0;
      await shut({ t: "switched-off" });
      await saveVersions();
    }).catch((err) => log.error({ why: kindOf(err) }, "the switch for Smarts could not be read"));
    return turn;
  }

  return {
    look,
    state: () => state,
    address: () => address,
    /** How the finished versions that the process has made are saved (versions.ts). */
    saveVersionsBy(save: () => Promise<void>) {
      saveVersions = save;
    },
    /**
     * Has a finished version made of what is in this document's draft now, saves it, and then does `work`. What people type
     * meanwhile waits until that is done. `work` also comes without a version: after FINISH_MS, and at once if the process isn't
     * there. Whether there is one is read from the database (versions.ts). `never`: there can't ever be one.
     */
    async whileFinished<T>(documentId: string, work: (never: boolean) => Promise<T>): Promise<T> {
      const running = child;
      if (!running?.connected || state !== "ready") return work(false);
      const id = ++lastAsked;
      try {
        const never = await new Promise<boolean>((resolve) => {
          const patience = setTimeout(() => resolve(false), FINISH_MS);
          asked.set(id, (never) => (clearTimeout(patience), resolve(never)));
          running.send({ t: "finish", id, documentId } satisfies ToService, () => undefined);
        });
        await saveVersions();
        return await work(never);
      } finally {
        asked.delete(id);
        if (running.connected) running.send({ t: "go-on", id } satisfies ToService, () => undefined);
      }
    },
    /** Everything that has arrived is saved; then the process ends, after at most 5 seconds. What it has finished is saved too, with all that follows. */
    async stop() {
      ended = true;
      await shut({ t: "stop" });
      state = "off";
      await saveVersions();
    },
  };
}

export type SmartsSupervisor = ReturnType<typeof createSmartsSupervisor>;

/** In a server that isn't meant to run them. */
export const NO_SMARTS: Pick<SmartsSupervisor, "address" | "state" | "look"> = { address: () => null, state: () => "off", look: async () => undefined };
