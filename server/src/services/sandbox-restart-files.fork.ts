import type { EnvironmentLease, RemoteWorkspaceAuthority } from "@paperclipai/shared";

/**
 * Fork: tells the agent when a restart of the sandbox's kernel damaged files of its last turn. It changes no file of the task.
 *
 * A kernel keeps what a program wrote in its memory for up to 30 seconds. If it restarts in that time, new files come back empty
 * and lengthened ones with zeros in them, all with their old times. A new boot number alone doesn't say so: a sandbox that slept for
 * long wakes on another machine, with another boot and every file in place. So each save leaves a list of the files written last in
 * the sandbox, with their checksums, and a start on another boot compares them, in a command that each start sends anyway.
 */
const KEY = "remoteWorkspaceBoot";
const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const BOOT_ID = "/proc/sys/kernel/random/boot_id", LIST = "workspace-last-writes.json";
const MAX_FILES = 100, MAX_BYTES = 16 * 1024 * 1024, MAX_NAMES = 10;

/** What a capture says of the files written last: the list's name and the boot. */
export type LastWrites = { id: string; boot: string };
/** What the agent hears. Without names, nobody knows which files are damaged, or whether any is. */
export type RestartNotice = { files?: string[]; more?: boolean };
type Boot = { providerLeaseId: string; remoteCwd: string; /** The last start, and the boot on which it found the folder. */ epoch: number; turn?: string;
  saved?: LastWrites & { snapshotId: string }; /** Told to each start until a turn's files are saved. */ notice?: RestartNotice };
/** `files`: the damaged ones, `lost`: the list itself is, `unread`: no answer. */
export type RestartLook = { boot?: string; files?: string[] | "lost" | "unread" };

/** In-box, for a capture: `recent` holds [change time in ns, path] of the folder's files. Without a list the next start does not compare. */
export const NOTE_LAST_WRITES = String.raw`const noteLastWrites=async(root,recent,id)=>{const crypto=require('node:crypto'),files=[];let room=${MAX_BYTES};
  for(const [,name] of recent.sort((a,b)=>a[0]<b[0]?1:-1).slice(0,${MAX_FILES})){const file=path.join(root,name),s=await fs.lstat(file);
   if(s.isFile()&&s.size<=room){room-=s.size;files.push([name,s.size,crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex'),Math.round(s.mtimeMs)]);}}
  const list=path.join(root,'.paperclip-runtime','${LIST}'),temp=list+'.'+crypto.randomUUID()+'.tmp';
  await fs.writeFile(temp,JSON.stringify({id,files}),{mode:0o600,flag:'wx'});await fs.rename(temp,list);
  return {id,boot:(await fs.readFile('${BOOT_ID}','utf8')).trim()};};`;

/**
 * In-box, on another boot than the save's: reads the listed files and writes nothing. A file with another time is a program's work.
 * The change time says nothing: a wake on another machine makes it new. A provider can round the other one when it brings a disk back.
 */
const LOOK = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),crypto=require('node:crypto');(async()=>{const was=JSON.parse(process.argv[1]);
 const list=await fs.readFile(path.join(was.root,'.paperclip-runtime','${LIST}'),'utf8').then(JSON.parse).catch(e=>e.code==='ENOENT'?undefined:null);
 // While the provider still fetches the disk (FUSE), a file can be missing that is there a little later.
 if(!list&&list!==null&&(await fs.statfs(was.root)).type===0x65735546)return 'unread';if(list?.id!==was.id)return 'lost';
 const left=[...list.files],found=[];await Promise.all(Array.from({length:16},async()=>{while(left.length){const [name,size,sha,time]=left.shift(),file=path.join(was.root,name);
  const s=await fs.lstat(file).catch(()=>null);if(!s?.isFile()||Math.abs(s.mtimeMs-time)>1000)continue;
  if(s.size!==size||crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex')!==sha)found.push(name);}}));
 return found.sort().slice(0,${MAX_NAMES + 1});})().then(files=>process.stdout.write(JSON.stringify(files)));`;
/** In-box, ahead of the `script` of a start: one line with the boot and that answer. The look has a process and a time limit of its own. */
export const withRestartLook = (script: string) => String.raw`{const found={};try{found.boot=require('node:fs').readFileSync('${BOOT_ID}','utf8').trim();
 if(process.argv[2]&&JSON.parse(process.argv[2]).boot!==found.boot){found.files='unread';found.files=JSON.parse(require('node:child_process').execFileSync(process.execPath,
  ['-e',${JSON.stringify(LOOK)},'--',process.argv[2]],{encoding:'utf8',timeout:15000,killSignal:'SIGKILL',stdio:['ignore','pipe','ignore'],env:{...process.env,UV_THREADPOOL_SIZE:'16'}}));}}catch{}
 process.stdout.write(JSON.stringify(found)+'\n');}
${script}`;

/** Splits that line from the script's own output. */
export function readRestartLook(stdout: string): { look?: RestartLook; output: string } {
  const end = stdout.indexOf("\n");
  if (!stdout.startsWith("{") || end < 0) return { output: stdout.trim() };
  const { boot, files } = JSON.parse(stdout.slice(0, end)) as RestartLook;
  return { look: { boot: UUID.test(boot ?? "") ? boot : undefined,
    files: Array.isArray(files) ? files.map(name => String(name).slice(0, 300)) : files }, output: stdout.slice(end + 1).trim() };
}

/** The sandbox's word: anything but the exact form is none. */
export function readLastWrites(value: unknown): LastWrites | undefined {
  const { id, boot } = (value ?? {}) as Partial<Record<keyof LastWrites, unknown>>;
  return typeof id === "string" && UUID.test(id) && typeof boot === "string" && UUID.test(boot) ? { id, boot } : undefined;
}

type Metadata = Record<string, unknown> | null | undefined;
type Place = { providerLeaseId: string | null; remoteCwd?: string } | null | undefined;
function readBoot(metadata: Metadata, place: Place): Boot | null {
  const boot = metadata?.[KEY] as Boot | undefined;
  return boot && place && boot.providerLeaseId === place.providerLeaseId && boot.remoteCwd === place.remoteCwd ? boot : null;
}

/** What the look compares with: the save that the folder still equals, if it came out of this very sandbox and this run may write there. */
export function restartQuestion(workspace: { companyId: string; metadata?: Metadata } | null, authority: RemoteWorkspaceAuthority | null,
  lease: Pick<EnvironmentLease, "companyId" | "environmentId" | "providerLeaseId" | "heartbeatRunId">): string {
  const place = authority?.location;
  if (!workspace || !place || workspace.companyId !== lease.companyId || authority.writerRunId !== lease.heartbeatRunId || authority.dirty
    || place.environmentId !== lease.environmentId || place.providerLeaseId !== lease.providerLeaseId) return "";
  const saved = readBoot(workspace.metadata, place)?.saved;
  return saved && saved.snapshotId === authority.snapshotId ? JSON.stringify({ root: place.remoteCwd, id: saved.id, boot: saved.boot }) : "";
}

/** What this start found. A turn that broke off left no list to compare with, so there only the boot speaks. */
export function filesAfterRestart(metadata: Metadata, authority: RemoteWorkspaceAuthority, look?: RestartLook): RestartNotice | "unread" | null {
  const was = readBoot(metadata, authority.location);
  if (!was || !look) return null;
  if (!look.boot || look.files === "unread") return was.turn || was.saved ? "unread" : null;
  if (authority.dirty) return was.turn && was.turn !== look.boot ? {} : null;
  if (look.files === "lost") return {};
  return look.files?.length ? { files: look.files.slice(0, MAX_NAMES), more: look.files.length > MAX_NAMES } : null;
}

export function bootAtStart(metadata: Metadata, { location, epoch }: RemoteWorkspaceAuthority, look: RestartLook | undefined, found: RestartNotice | "unread" | null) {
  if (!look) return {};
  const was = readBoot(metadata, location), now = found === "unread" ? null : found;
  return { [KEY]: { providerLeaseId: location!.providerLeaseId, remoteCwd: location!.remoteCwd, epoch, turn: look.boot,
    saved: now ? undefined : was?.saved, notice: now ?? was?.notice } };
}

/**
 * What a turn's last save keeps. If the boot changed since the turn's start, the save itself may hold damaged files, and the next
 * turn hears of it. `found`: nobody knew that yet. `heard`: the run ended in the ordinary way, so its agent had what was to be said.
 */
export function bootAtSave(metadata: Metadata, { location, epoch, snapshotId }: RemoteWorkspaceAuthority,
  captured: { boot?: string; lastWrites?: LastWrites } | null, heard: boolean) {
  const was = readBoot(metadata, location), restarted = Boolean(was?.turn && was.epoch === epoch && captured?.boot && captured.boot !== was.turn);
  return { found: restarted && !was?.notice, record: { [KEY]: { providerLeaseId: location!.providerLeaseId, remoteCwd: location!.remoteCwd, epoch, turn: was?.turn,
    saved: captured?.lastWrites ? { ...captured.lastWrites, snapshotId } : undefined, notice: restarted ? {} : heard ? undefined : was?.notice } } };
}

/** One sentence for the agent, or nothing. */
export function restartNotice(metadata: Metadata, place: Place): string | undefined {
  const notice = readBoot(metadata, place)?.notice;
  if (!notice) return undefined;
  if (!notice.files) return "The machine restarted since your last turn began: files written in the last 30 seconds before that can be empty or incomplete, so check them before you build on them.";
  return `The machine restarted after your last turn, and these files in your task folder no longer have the content that was saved: ${notice.files.map(name => JSON.stringify(name)).join(", ")}`
    + `${notice.more ? " and others" : ""}; other files from that turn can be damaged too, so check them before you build on them.`;
}
