import type { RemoteWorkspaceAuthority } from "@paperclipai/shared";

/**
 * Fork: whether the files of a task's folder outlived a restart of the sandbox's kernel.
 *
 * A kernel keeps what a program wrote in its memory for up to 30 seconds. If it restarts in that time, new files come back empty
 * and lengthened ones with zeros in them. A new boot number alone doesn't say so: a sandbox that slept for long wakes on another
 * machine, with another boot and with every file in place. So each save leaves a list in the sandbox of the files written last, with
 * their checksums, and a start on another boot compares them. It does that in a command that each start sends anyway.
 */
const KEY = "remoteWorkspaceBoot";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const BOOT_ID = "/proc/sys/kernel/random/boot_id", LIST = "workspace-last-writes.json";
/** The newest files show a loss, because a kernel writes the oldest ones first. So a few are enough, also after a turn that wrote many. */
const MAX_FILES = 100, MAX_BYTES = 16 * 1024 * 1024;

/** What a capture says of the files written last: the list's name, the boot, and the time from which a change is not in the save. */
export type LastWrites = { id: string; boot: string; at: number };
type Boot = { providerLeaseId: string; remoteCwd: string; /** The last start, and the boot on which it found the folder. */ epoch: number; turn?: string;
  saved?: LastWrites & { snapshotId: string }; /** Told to each start until a turn's files are saved. */ notice?: FilesAfterRestart };
/** `restored`: the folder came out of its last save. `kept`: it has work that no save has, so it stayed as it was. */
export type FilesAfterRestart = "restored" | "kept";
export type RestartLook = { boot?: string; files?: "whole" | "hurt" | "kept" | "unread" };

/** In-box, for a capture: `recent` holds [change time in ns, path] of the folder's files. Without a list the next start does not compare. */
export const NOTE_LAST_WRITES = String.raw`const noteLastWrites=async(root,recent,id,at)=>{const crypto=require('node:crypto'),files=[];let room=${MAX_BYTES};
  for(const [,name] of recent.sort((a,b)=>a[0]<b[0]?1:-1).slice(0,${MAX_FILES})){const file=path.join(root,name),s=await fs.lstat(file);
   if(s.isFile()&&s.size<=room){room-=s.size;files.push([name,s.size,crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex')]);}}
  const list=path.join(root,'.paperclip-runtime','${LIST}'),temp=list+'.'+crypto.randomUUID()+'.tmp';
  await fs.writeFile(temp,JSON.stringify({id,files}),{mode:0o600,flag:'wx'});await fs.rename(temp,list);
  return {id,at,boot:(await fs.readFile('${BOOT_ID}','utf8')).trim()};};`;

/** In-box, on another boot than the save's: what became of the files that the save names. */
const LOOK = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),crypto=require('node:crypto');(async()=>{
 const was=JSON.parse(process.argv[1]),runtime=path.join(was.root,'.paperclip-runtime'),json=async name=>JSON.parse(await fs.readFile(path.join(runtime,name),'utf8'));
 const list=await json('${LIST}').catch(()=>null);let hurt=list?.id!==was.id;
 // While the provider still fetches the disk (FUSE), a file can be missing that is there a little later.
 if(hurt&&(await fs.statfs(was.root)).type===0x65735546)return 'unread';
 const left=hurt?[]:list.files;
 await Promise.all(Array.from({length:16},async()=>{for(let next;!hurt&&(next=left.pop());){const [name,size,sha]=next,file=path.join(was.root,name);
  const s=await fs.lstat(file).catch(()=>null);if(!s?.isFile()||s.mtimeMs>was.at)continue;
  if(s.size!==size||crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex')!==sha)hurt=true;}}));
 if(!hurt)return 'whole';
 // What a program wrote after the save is in no save. And only a folder whose own receipts are whole can be replaced.
 const later=async dir=>{for(const entry of await fs.readdir(dir,{withFileTypes:true})){const file=path.join(dir,entry.name);
  if(file===runtime||entry.name==='index'&&path.basename(dir)==='.git')continue;
  if(entry.isDirectory()?await later(file):(await fs.lstat(file)).mtimeMs>was.at)return true;}return false;};
 const receipts=await Promise.all(['workspace-restored.json','workspace-ready.json'].map(name=>json(name)
  .then(value=>/^[a-f0-9]{64}$/.test(value.identity??value.preparationIdentity),error=>error.code==='ENOENT'?null:false)));
 return receipts.includes(true)&&!receipts.includes(false)&&!await later(was.root)?'hurt':'kept';
})().then(word=>process.stdout.write(word));`;
/** In-box, ahead of the `script` of a start: one line with the boot and that word. The look has a process and a time limit of its own. */
export const withRestartLook = (script: string) => String.raw`{const found={};try{found.boot=require('node:fs').readFileSync('${BOOT_ID}','utf8').trim();
 if(process.argv[2]&&JSON.parse(process.argv[2]).boot!==found.boot){found.files='unread';found.files=require('node:child_process').execFileSync(process.execPath,
  ['-e',${JSON.stringify(LOOK)},'--',process.argv[2]],{encoding:'utf8',timeout:15000,killSignal:'SIGKILL',stdio:['ignore','pipe','ignore'],env:{...process.env,UV_THREADPOOL_SIZE:'16'}});}}catch{}
 process.stdout.write(JSON.stringify(found)+'\n');}
${script}`;

/** Splits that line from the script's own output. */
export function readRestartLook(stdout: string): { look?: RestartLook; output: string } {
  const end = stdout.indexOf("\n");
  if (!stdout.startsWith("{") || end < 0) return { output: stdout.trim() };
  const look = JSON.parse(stdout.slice(0, end)) as RestartLook;
  return { look: { boot: UUID.test(look.boot ?? "") ? look.boot : undefined, files: look.files }, output: stdout.slice(end + 1).trim() };
}

/** The sandbox's word: anything but the exact form is none. */
export function readLastWrites(value: unknown): LastWrites | undefined {
  const { id, boot, at } = (value ?? {}) as Partial<Record<keyof LastWrites, unknown>>;
  return typeof id === "string" && UUID.test(id) && typeof boot === "string" && UUID.test(boot) && Number.isSafeInteger(at) ? { id, boot, at: at as number } : undefined;
}

type Place = { providerLeaseId: string | null; remoteCwd?: string } | null | undefined;
function readBoot(metadata: Record<string, unknown> | null | undefined, place: Place): Boot | null {
  const boot = metadata?.[KEY] as Boot | undefined;
  return boot && place && boot.providerLeaseId === place.providerLeaseId && boot.remoteCwd === place.remoteCwd ? boot : null;
}

/** What the look compares with: the save that the folder still equals, if it came out of this very sandbox. */
export function restartQuestion(metadata: Record<string, unknown> | null | undefined, authority: RemoteWorkspaceAuthority | null, providerLeaseId: string | null): string {
  const saved = authority?.location?.providerLeaseId === providerLeaseId && !authority?.dirty ? readBoot(metadata, authority?.location)?.saved : undefined;
  return saved && saved.snapshotId === authority?.snapshotId ? JSON.stringify({ root: authority.location!.remoteCwd, id: saved.id, at: saved.at, boot: saved.boot }) : "";
}

/** What this start has to do. Work that isn't saved yet stays, whatever the look says. */
export function filesAfterRestart(metadata: Record<string, unknown> | null | undefined, authority: RemoteWorkspaceAuthority, look?: RestartLook): FilesAfterRestart | "unread" | null {
  const was = readBoot(metadata, authority.location);
  if (!was || !look) return null;
  if (!look.boot || look.files === "unread") return was.turn || was.saved ? "unread" : null;
  if (authority.dirty) return was.turn && was.turn !== look.boot ? "kept" : null;
  return look.files === "hurt" ? "restored" : look.files === "kept" ? "kept" : null;
}

export function bootAtStart(metadata: Record<string, unknown> | null | undefined, { location, epoch }: RemoteWorkspaceAuthority, look: RestartLook | undefined, found: ReturnType<typeof filesAfterRestart>) {
  if (!look) return {};
  const was = readBoot(metadata, location), now = found === "unread" ? null : found;
  return { [KEY]: { providerLeaseId: location!.providerLeaseId, remoteCwd: location!.remoteCwd, epoch, turn: look.boot,
    saved: now ? undefined : was?.saved, notice: now ?? was?.notice } };
}

/**
 * What a turn's last save keeps. If the boot changed since the turn's start, the save itself may hold damaged files, and the next
 * turn hears of it. `found`: nobody knew that yet. `heard`: the run ended in the ordinary way, so its agent had what was to be said.
 */
export function bootAtSave(metadata: Record<string, unknown> | null | undefined, { location, epoch, snapshotId }: RemoteWorkspaceAuthority,
  captured: { boot?: string; lastWrites?: LastWrites } | null, heard: boolean) {
  const was = readBoot(metadata, location), restarted = Boolean(was?.turn && was.epoch === epoch && captured?.boot && captured.boot !== was.turn);
  const notice = restarted ? "kept" : heard ? undefined : was?.notice;
  return { found: restarted && was?.notice !== "kept", record: { [KEY]: { providerLeaseId: location!.providerLeaseId, remoteCwd: location!.remoteCwd, epoch, turn: was?.turn,
    saved: captured?.lastWrites ? { ...captured.lastWrites, snapshotId } : undefined, notice } } };
}

const NOTICES: Record<FilesAfterRestart, string> = {
  restored: "The machine restarted after your last turn and damaged some of its files, so your task folder was put back from the save made at the end of that turn; installed dependencies such as `node_modules` are not in a save.",
  kept: "The machine restarted since your last turn began, and your task folder stayed as it was: files written in the last 30 seconds before that can be empty or incomplete, so check them before you build on them.",
};
/** One sentence for the agent, or nothing. */
export function restartNotice(metadata: Record<string, unknown> | null | undefined, place: Place): string | undefined {
  const notice = readBoot(metadata, place)?.notice;
  return notice && NOTICES[notice];
}
