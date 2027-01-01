// Fork: a start asks the sandbox for the state of the conversation's last Runner, and the file is not there. That alone proves nothing: a
// sandbox that was just woken can hide a file for a while. So the start looks for it for a minute. Is it there again, the start goes
// on. When the disk itself said at every look that there is no such file, it is gone for good, and each later start would fall at the same
// place. The start then writes that down before it ends, and the next one begins a new conversation (pre-turn-session.ts).
import { setTimeout as delay } from "node:timers/promises";
import { and, eq, isNull } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";
import { ROOT_MOUNT } from "../remote-workspace-transport.js";

type Asked = { runner: Pick<CommandManagedRuntimeRunner, "execute">; statePath: string };
const asked = new WeakMap<object, Asked>();
/** Remembers where the state was asked for when it could not be read. The error itself stays as it is. */
export function stateNotRead<T extends Error>(error: T, where: Asked): T {
  asked.set(error, where);
  return error;
}

export const RUNNER_STATE_LOOK = { forMs: 60_000, everyMs: 2_000 };

// "Not there" is only the file system's own "no such file", and the nearest folder that exists must say the same in its list. A folder that can't
// be entered or read, any other error, and a disk that is still coming back (a FUSE layer until the provider puts the real one in its place)
// answer nothing. A state that a start has put aside is not gone: before a restore it lies beside the file, else among the epochs.
const lookScript = () => ROOT_MOUNT + String.raw`
const fs=require('node:fs'),path=require('node:path'),[folder,file]=process.argv.slice(1),runner=path.dirname(file),epochs=path.join(runner,'../authority-epochs');
const at=entry=>{try{return fs.lstatSync(entry)}catch(error){if(error.code==='ENOENT')return null;throw error;}};
(async()=>{
 fs.readdirSync(folder);
 if(at(file))return 'there';
 let missing=file,near=runner;
 while(!at(near)){missing=near;near=path.dirname(near);}
 const list=fs.readdirSync(near);
 if(path.relative(folder,near).startsWith('..')||list.includes(path.basename(missing)))throw Error('undecided');
 const state=path.basename(file)==='runner-state.json';
 if(state&&near===runner&&list.some(name=>name.startsWith('runner-state.json.before-restore-')))return 'aside';
 if(state&&at(epochs))for(const name of fs.readdirSync(epochs))if(at(path.join(epochs,name,'runner-state.json')))return 'aside';
 for(const place of [folder,near]){const mount=await rootMount(place);if(!mount||onFuse(mount))throw Error('undecided');}
 return 'gone';
})().then(word=>process.stdout.write(word),()=>process.exit(3));`;

/** Null: no answer, or none that decides anything. That counts for nothing. */
async function look({ runner, statePath }: Asked): Promise<"there" | "aside" | "gone" | null> {
  const folder = statePath.slice(0, statePath.lastIndexOf("/.paperclip-runtime/"));
  if (!folder || folder === statePath) return null;
  const seen = await runner.execute({ command: "node", args: ["-e", lookScript(), folder, statePath], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  const word = seen?.exitCode === 0 && !seen.timedOut ? seen.stdout.trim() : null;
  return word === "there" || word === "aside" || word === "gone" ? word : null;
}

/** Whether this file of the conversation is gone for good: the disk itself said so at every look for 60 seconds. */
export async function staysGone(where: Asked, signal?: AbortSignal): Promise<boolean> {
  for (const until = Date.now() + RUNNER_STATE_LOOK.forMs; ;) {
    if (await look(where) !== "gone" || signal?.aborted) return false;
    if (Date.now() >= until) return true;
    if (!await delay(RUNNER_STATE_LOOK.everyMs, true, { signal }).catch(() => false)) return false;
  }
}

/** Runs what a start reads before it claims its conversation, and once more when a state that was missing is there after all. */
export async function lookingForRunnerState(input: { db: Db; run: { companyId: string; runId: string }; signal?: AbortSignal },
  read: () => Promise<void>): Promise<void> {
  try { return await read(); } catch (error) {
    const where = error instanceof Error ? asked.get(error) : undefined;
    if (!where) throw error;
    const until = Date.now() + RUNNER_STATE_LOOK.forMs;
    for (let every = true; ;) {
      const seen = await look(where);
      if (seen === "there") return read();
      every &&= seen === "gone";
      // One look without that word is enough to leave it open, and then there is nothing to wait for.
      if (!every || input.signal?.aborted) throw error;
      if (Date.now() >= until) break;
      await delay(RUNNER_STATE_LOOK.everyMs, undefined, { signal: input.signal }).catch(() => { throw error; });
    }
    if (await noteRunnerStateGone(input.db, input.run)) {
      logger.warn({ companyId: input.run.companyId, runId: input.run.runId }, "The sandbox no longer has the state of the conversation's last Runner; the task goes on in a new conversation");
    }
    throw error;
  }
}

async function noteRunnerStateGone(db: Db, run: { companyId: string; runId: string }): Promise<boolean> {
  const noted = await db.update(nativeRunFinalizations).set({ failureDetail: { runnerStateInSandbox: "gone" }, updatedAt: new Date() }).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.runId), eq(nativeRunFinalizations.phase, "observed"),
    eq(nativeRunFinalizations.attempt, 0), isNull(nativeRunFinalizations.resultId))).returning({ runId: nativeRunFinalizations.runId });
  return noted.length === 1;
}
