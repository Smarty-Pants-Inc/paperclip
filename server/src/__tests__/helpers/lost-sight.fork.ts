// Fork: what a test needs to take a Runner at work out of the server's sight: the way to its port breaks, the provider has no answer for
// a command, the machine sleeps, starts anew or falls silent. And a model whose turn says one word after the other until it may end.
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, readFileSync, readlinkSync, writeFileSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import type { Socket } from "node:net";
import { join } from "node:path";

/** Each box is a machine with a boot of its own. The file beside its folder can be changed while it runs. */
const bootFile = (files: string) => `${files}.boot`;
export function ownBoot(files?: string): string[] {
  if (!files) return [];
  writeFileSync(bootFile(files), `${randomUUID()}\n`);
  return ["--ro-bind", bootFile(files), "/proc/sys/kernel/random/boot_id"];
}

const broken = new Set<number>(), connected = new Map<number, Set<Socket>>();
/** Whether a connection gets through to the box of this process. */
export function getsThrough(box: number, outer: Socket): boolean {
  if (broken.has(box)) { outer.on("error", () => undefined).destroy(); return false; }
  const known = connected.get(box) ?? connected.set(box, new Set()).get(box)!;
  known.add(outer);
  outer.once("close", () => known.delete(outer));
  return true;
}
function breakWay(box: number) {
  broken.add(box);
  // An error ends both halves, as `startBox` has it.
  for (const outer of connected.get(box) ?? []) outer.destroy(new Error("The way to the box broke"));
}

/** Loaded into the model stand-in before all else. It sees what that says to the Runner, one line for each message. */
export const wordByWord = (shared: string) => `
(() => {
  const fs = require("node:fs"), shared = ${JSON.stringify(shared)}, say = process.stdout.write.bind(process.stdout);
  let turn = null, held = [], words = [], speak = null;
  // The Stops that wait for their answer, each with it once the model has given one.
  const unconfirmed = new Map();
  const give = (method, params) => say(JSON.stringify({ method, params: { threadId: turn.threadId, turnId: turn.id, ...params } }) + "\\n");
  const end = () => {
    clearInterval(speak); speak = null;
    give("item/completed", { item: { id: "words-" + turn.id, type: "agentMessage", phase: "commentary", text: words.join("") } });
    turn = null;
    for (const line of held.splice(0)) say(line);
  };
  process.stdout.write = line => {
    const frame = JSON.parse(line);
    if (unconfirmed.has(frame.id)) { unconfirmed.set(frame.id, line); return true; }
    if (turn && frame.method) { held.push(line); return true; }
    const sent = say(line);
    if (frame.method === "turn/started" && fs.existsSync(shared + "/say-words")) {
      fs.renameSync(shared + "/say-words", shared + "/says-words");
      turn = { id: frame.params.turn.id, threadId: frame.params.threadId }; words = [];
      give("item/started", { item: { id: "words-" + turn.id, type: "agentMessage", phase: "commentary", text: "" } });
      speak = setInterval(() => {
        if (fs.existsSync(shared + "/end-now")) { fs.rmSync(shared + "/end-now"); end(); return; }
        words.push("w" + (words.length + 1) + " ");
        fs.writeFileSync(shared + "/said", String(words.length));
        give("item/agentMessage/delta", { itemId: "words-" + turn.id, delta: words.at(-1) });
      }, 250);
    }
    return sent;
  };
  // A person's Stop ends the turn where it is. While confirmations are withheld, the turn goes on and nobody hears of the Stop.
  require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
    const { id, method } = JSON.parse(line);
    if (method !== "turn/interrupt") return;
    fs.appendFileSync(shared + "/stops", "\\n");
    if (fs.existsSync(shared + "/withhold")) unconfirmed.set(id, null);
    else if (turn) end();
  });
  setInterval(() => {
    if (!unconfirmed.size || !fs.existsSync(shared + "/confirm-now")) return;
    fs.rmSync(shared + "/confirm-now");
    for (const line of unconfirmed.values()) if (line) say(line);
    unconfirmed.clear();
  }, 50).unref();
})();
`;

const spaceOf = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/pid`); } catch { return null; } };
const insideOf = (id: string) => { try { return Number(/^NSpid:.*\t(\d+)$/m.exec(readFileSync(`/proc/${id}/status`, "utf8"))?.[1]); } catch { return 0; } };
const isRunner = (id: string) => {
  try { return readFileSync(`/proc/${id}/cmdline`, "utf8").includes("\0--runner-id\0") && !/\) Z [^)]*$/.test(readFileSync(`/proc/${id}/stat`, "utf8")); } catch { return false; }
};
/** All that runs in the box but its first process and the provider's, or its Runners alone. */
function processes(box: number, runnersOnly = false): string[] {
  const own = spaceOf(box);
  if (!own || own === spaceOf(process.pid)) return [];
  return readdirSync("/proc").filter(id => /^\d+$/.test(id) && spaceOf(id) === own && insideOf(id) > 2 && (!runnersOnly || isRunner(id)));
}
function signalAll(ids: string[], signal: "SIGKILL" | "SIGSTOP" | "SIGCONT") {
  for (const id of ids) try { process.kill(Number(id), signal); } catch { /* already gone */ }
  return ids.length;
}

/** What the server hears when it looks at the Runner's process. */
export type Look = "lost" | "hangs" | "no home" | { says: string; after?: number };
type Box = { pid: number; outside(path: string): string; run(request: object): Promise<unknown> };

export function lostSight(boxes: Map<string, Box>, shared: string, home: string) {
  let asked: number[] = [], answers: Look[] = [];
  const asleep = new Set<string>(), silent = new Set<string>();
  /** The server asks whether the Runner's process lives. */
  const note = (params: any) => { if (params.args?.[2] === "paperclip-runner-monitor") asked.push(Date.now()); };
  const stopped = () => new Error("Boat box is stopped; resume it through Paperclip");
  return {
    /** The provider's answer where it is another one than usual. */
    async answer(method: string, params: any): Promise<unknown> {
      const id = params.providerLeaseId ?? params.lease?.providerLeaseId, box = boxes.get(id);
      if (!box) return undefined;
      if (silent.has(id)) {
        // The provider still lists the sandbox. Nothing in it answers, and it cannot be stopped.
        if (method === "environmentInspectLease") return { state: "active", providerLeaseId: id };
        if (method === "environmentExecute") note(params);
        throw new Error("Boat command result_unconfirmed, evidence=unknown (possibly ran).");
      }
      if (asleep.has(id)) {
        if (method === "environmentInspectLease" || method === "environmentStopLease") return { state: "stopped", providerLeaseId: id };
        if (method === "environmentResumeLease") {
          // It slept for long: the machine starts anew, and nothing of before is alive.
          while (signalAll(processes(box.pid), "SIGKILL"));
          writeFileSync(bootFile(box.outside(home)), `${randomUUID()}\n`);
          asleep.delete(id); broken.delete(box.pid);
          return undefined;
        }
        if (method === "environmentExecute") note(params);
        if (method !== "environmentDestroyLease" && method !== "environmentReleaseLease") throw stopped();
        return undefined;
      }
      if (method !== "environmentExecute" || params.args?.[2] !== "paperclip-runner-monitor") return undefined;
      note(params);
      const look = answers.shift();
      if (look === "lost") return { exitCode: null, signal: null, timedOut: false, stdout: "", stderr: "Boat lost the command when the sandbox stopped or restarted; its result is unknown." };
      if (typeof look === "object") {
        if (look.after) await new Promise(resolve => setTimeout(resolve, look.after));
        throw new Error(look.says);
      }
      if (look === "hangs") {
        await new Promise(resolve => setTimeout(resolve, params.timeoutMs));
        return { exitCode: null, signal: null, timedOut: true, stdout: "", stderr: "Command exceeded its budget; termination is not confirmed." };
      }
      if (look !== "no home") return undefined;
      // The home folder of a woken sandbox is not there yet: nothing can start in it, and no file in it can be read.
      const away = (path: string) => path === home || path.startsWith(`${home}/`) ? `/away${path}` : path;
      return box.run({ command: "sh", args: ["-c", 'cd -- "$0" || exit $?; exec "$@"', away(params.cwd ?? home), params.command, ...params.args.map(away)],
        cwd: "/", timeoutMs: params.timeoutMs, env: { PATH: process.env.PATH, HOME: home } });
    },
    /** The way to the Runner is gone, and the server's looks at its process get such answers. The way stays gone until `restore`. */
    lose(given: Look[] = []) {
      answers = [...given];
      asked = [];
      for (const { pid } of boxes.values()) breakWay(pid);
    },
    restore: () => { for (const { pid } of boxes.values()) broken.delete(pid); },
    /** How often the server has asked since then, and how long after its first question the latest one came. */
    looks: () => asked.length,
    askedFor: () => asked.length ? asked.at(-1)! - asked[0]! : 0,
    /** The machine falls silent for good. Its connections stay as they are, or they break. */
    fallSilent(connections: "stay" | "break") {
      asked = [];
      for (const [id, { pid }] of boxes) {
        silent.add(id);
        signalAll(processes(pid), "SIGSTOP");
        if (connections === "break") breakWay(pid);
      }
    },
    /** The Runner alone ends. What it had started may live on. */
    endRunner: () => { asked = []; for (const { pid } of boxes.values()) while (signalAll(processes(pid, true), "SIGKILL")); },
    /** The provider stops the sandbox. */
    stop() {
      asked = [];
      for (const [id, { pid }] of boxes) { asleep.add(id); signalAll(processes(pid), "SIGSTOP"); breakWay(pid); }
    },
    /** The machine crashes and is up again at once: nothing of before is alive, and the boot is another. */
    restart() {
      asked = [];
      for (const box of boxes.values()) {
        while (signalAll(processes(box.pid), "SIGKILL"));
        writeFileSync(bootFile(box.outside(home)), `${randomUUID()}\n`);
        breakWay(box.pid);
        broken.delete(box.pid);
      }
    },
    /** The Runners stand still for a moment after all that they say, as on a busy machine: the server's answer is there before they go on. */
    slowRunners() {
      const ids = [...boxes.values()].flatMap(({ pid }) => processes(pid, true));
      let pause: ReturnType<typeof setTimeout>;
      for (const { pid } of boxes.values()) for (const outer of connected.get(pid) ?? []) {
        const write = outer.write;
        outer.write = ((...said: Parameters<typeof write>) => {
          signalAll(ids, "SIGSTOP"); clearTimeout(pause);
          pause = setTimeout(() => signalAll(ids, "SIGCONT"), 50);
          return Reflect.apply(write, outer, said);
        }) as typeof write;
      }
    },
    /** The Runners that live now. */
    runners: () => [...boxes.values()].flatMap(({ pid }) => processes(pid, true)),
    /** The next turn says one word after the other until `endWords`. */
    sayWords: () => writeFile(join(shared, "say-words"), ""),
    said: () => existsSync(join(shared, "said")) ? Number(readFileSync(join(shared, "said"), "utf8")) : 0,
    endWords: () => writeFile(join(shared, "end-now"), ""),
    /** From now on the model confirms no Stop until `confirmStops`, and a turn that says words goes on. */
    withholdConfirmations: () => writeFile(join(shared, "withhold"), ""),
    /** It confirms those it has got by now. Later ones stay without an answer. */
    confirmStops: () => writeFile(join(shared, "confirm-now"), ""),
    /** How many Stops it has got. */
    stops: () => existsSync(join(shared, "stops")) ? readFileSync(join(shared, "stops"), "utf8").length : 0,
  };
}
