// Fork: what can go wrong when a saved folder is fetched from a sandbox, and what is left in the sandboxes in the end.
import { readFile, readdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { channel } from "./sandbox-conversation.fork.test-worker.js";

type Box = { outside(path: string): string };
type Operations = { files: { targetPath: string; kind: string }[] }[];
type Ask = ReturnType<typeof channel>;
type Answer = { stdout: string };

export function savedFolders(boxes: Map<string, Box>, home: string) {
  let refused = false, withoutLines = false, short = 0, ask: Ask | undefined;
  /** What is wrong with the server's looks at the conversation file, and whether a copy came short by now. */
  let measures: "none just before the copy" | "cut after a short save" | "none once after a short save" | "no head" | null = null;
  let cameShort = false, measured = false, copies = 0, spoiled = 0;
  return {
    async fetch<T>(operations: Operations, run: () => Promise<T>): Promise<T> {
      const folders = operations.flatMap(({ files }) => files).filter(({ kind }) => kind === "directory").map(({ targetPath }) => targetPath);
      if (refused && folders.length) throw new Error("Boat signed download failed");
      const done = await run();
      for (const folder of folders) for (const name of (await readdir(folder, { recursive: true })).filter(name => name.endsWith("/session.jsonl"))) {
        copies++;
        if (withoutLines) { withoutLines = false; await rm(join(folder, name)); continue; }
        if (!short) continue;
        short--;
        cameShort = true;
        await writeFile(join(folder, name), `${(await readFile(join(folder, name), "utf8")).split("\n").slice(0, -3).join("\n")}\n`);
      }
      return done;
    },
    async command<T extends Answer>(args: string[], run: (args: string[]) => Promise<T>): Promise<T> {
      if (!measures || !args[1]?.includes("sha256sum") || !args[1].includes("base64 <")) return run(args);
      if (measures === "no head") return run(args.with(1,
        `d=$(mktemp -d); for b in base64 tr wc timeout sha256sum; do ln -s "$(command -v $b)" "$d/$b"; done; PATH=$d; ${args[1]}`));
      const answer = await run(args);
      if (measures === "none just before the copy") {
        if (cameShort) return answer;
        if (!measured) {
          measured = /#\d+ [0-9a-f]{64}/.test(answer.stdout);
          return answer;
        }
      } else if (!cameShort) return answer;
      spoiled++;
      const [journals = ""] = answer.stdout.split("#");
      if (measures === "cut after a short save") return { ...answer, stdout: journals };
      measures = null;
      return { ...answer, stdout: `${journals}#-\n` };
    },
    heard: (server: Ask) => ask = server,
    /** The task is done, and what the board's route then does with its sandboxes, by the newest server. */
    finish: () => ask!("finish"),
    /** From now on every download of a saved folder fails, or none does. */
    refuse: (on: boolean) => { refused = on; },
    /** The next download of a saved folder comes without its conversation. */
    loseNextLines: () => { withoutLines = true; },
    /** So many downloads of the conversation come without its last two lines, which are one turn. The sandbox keeps the whole file. */
    shorten: (times: number) => { short = times; },
    /** Change a provider reply before or after a short copy, never the sandbox's own conversation. */
    spoilMeasures: (how: typeof measures) => { measures = how; measured = cameShort = false; copies = spoiled = 0; },
    transfers: () => ({ copies, spoiled }),
    /** The conversations whose lines still lie in a sandbox, also in a folder that was put aside. */
    async inBoxes() {
      const found = new Set<string>();
      for (const box of boxes.values()) for (const path of await readdir(box.outside(home), { recursive: true }))
        if (path.endsWith(".jsonl") && path.includes("pi-sessions")) for (const [id] of (await readFile(join(box.outside(home), path), "utf8")).matchAll(/[0-9a-f-]{36}/g)) found.add(id);
      return found;
    },
    boxes: () => boxes.size,
  };
}
