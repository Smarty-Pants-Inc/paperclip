import type { EnvironmentLease, RemoteWorkspaceAuthority } from "@paperclipai/shared";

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
/** `restored`: every file known to be damaged came out of the save. `kept`: some can still be damaged, and no save can tell. */
export type FilesAfterRestart = "restored" | "kept";
export type RestartLook = { boot?: string; files?: "whole" | "hurt" | "unread" };

/** In-box, for a capture: `recent` holds [change time in ns, path] of the folder's files. Without a list the next start does not compare. */
export const NOTE_LAST_WRITES = String.raw`const noteLastWrites=async(root,recent,id,at)=>{const crypto=require('node:crypto'),files=[];let room=${MAX_BYTES};
  for(const [,name] of recent.sort((a,b)=>a[0]<b[0]?1:-1).slice(0,${MAX_FILES})){const file=path.join(root,name),s=await fs.lstat(file);
   if(s.isFile()&&s.size<=room){room-=s.size;files.push([name,s.size,crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex'),Math.round(s.mtimeMs)]);}}
  const list=path.join(root,'.paperclip-runtime','${LIST}'),temp=list+'.'+crypto.randomUUID()+'.tmp';
  await fs.writeFile(temp,JSON.stringify({id,files}),{mode:0o600,flag:'wx'});await fs.rename(temp,list);
  return {id,at,boot:(await fs.readFile('${BOOT_ID}','utf8')).trim()};};`;

/**
 * In-box, for both programs below. Work that is in no save must survive, so a file counts as damaged only if nobody can have changed it
 * after the save: it has its time from then. `cp -p`, `mv` and `tar` keep an old time, and only the change time shows them. But a new
 * machine gives every file a new change time. So that one counts as long as the folder's own receipt is still from before the save.
 */
const FILES = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),crypto=require('node:crypto');
const was=JSON.parse(process.argv[1]),runtime=path.join(was.root,'.paperclip-runtime'),listFile=path.join(runtime,'${LIST}');
const readList=()=>fs.readFile(listFile,'utf8').then(text=>{const list=JSON.parse(text);return list.id===was.id?list:null;}).catch(e=>e.code==='ENOENT'?undefined:null);
const onSameDisk=async()=>{for(const name of ['workspace-restored.json','workspace-ready.json']){const s=await fs.lstat(path.join(runtime,name)).catch(()=>null);if(s?.ctimeMs<=was.at)return true;}return false;};
// A provider can round the time when it brings a disk back.
const asSaved=(s,same,time)=>s.isFile()&&!(same&&s.ctimeMs>was.at)&&(time===undefined?s.mtimeMs<=was.at:Math.abs(s.mtimeMs-time)<=1000);
const damaged=async([name,size,sha,time],same)=>{const file=path.join(was.root,name),s=await fs.lstat(file).catch(()=>null);
 return Boolean(s)&&asSaved(s,same,time)&&(s.size!==size||crypto.createHash('sha256').update(await fs.readFile(file)).digest('hex')!==sha);};
const each=(items,act)=>Promise.all(Array.from({length:16},async()=>{while(items.length)await act(items.pop());}));`;

/** In-box, on another boot than the save's: whether a file on the save's list is damaged. */
const LOOK = FILES + String.raw`(async()=>{const list=await readList(),same=await onSameDisk();
 // While the provider still fetches the disk (FUSE), a file can be missing that is there a little later.
 if(list===undefined&&(await fs.statfs(was.root)).type===0x65735546)return 'unread';
 if(!list||list.put)return 'hurt';
 let hurt=false;await each([...list.files],async file=>{if(!hurt&&await damaged(file,same))hurt=true;});return hurt?'hurt':'whole';
})().then(word=>process.stdout.write(word));`;

/**
 * In-box: compares the folder with its save, unpacked at `beside`, and puts back what the kernel lost. Nothing else is touched and
 * nothing is cleared first, so a try that breaks off loses nothing. The list says so then, and the next start ends the work.
 */
export const PUT_BACK = FILES + String.raw`const putBack=async(beside,only)=>{
 const open=async dir=>{await fs.chmod(dir,0o700);for(const entry of await fs.readdir(dir,{withFileTypes:true}))if(entry.isDirectory())await open(path.join(dir,entry.name));};
 const old=await fs.lstat(beside).catch(()=>null);if(old){if(!old.isDirectory()||await fs.realpath(beside)!==beside)throw Error('unsafe_root');await open(beside);}
 if(only==='clear')return fs.rm(beside,{recursive:true,force:true});
 const read=await readList(),list=read??{id:was.id,files:[]},same=await onSameDisk(),times=new Map(list.files.map(file=>[file[0],file[3]]));
 // What a kernel lost is empty, cut off, or zeros where the save has something else. Anything else is somebody's work.
 const lost=async(file,saved)=>{const [a,b]=await Promise.all([fs.open(file),fs.open(saved)]);try{const x=Buffer.alloc(65536),y=Buffer.alloc(65536);
   const size=(await a.stat()).size,whole=(await b.stat()).size;let differs=size!==whole;if(size>whole)return false;
   for(let at=0;at<size;){const n=(await a.read(x,0,x.length,at)).bytesRead;if(!n||(await b.read(y,0,n,at)).bytesRead!==n)return false;at+=n;
    if(x.compare(y,0,n,0,n)){differs=true;for(let i=0;i<n;i++)if(x[i]!==y[i]&&x[i]!==0)return false;}}
   return differs;}finally{await a.close();await b.close();}};
 const names=[],found=[];
 const walk=async dir=>{for(const entry of await fs.readdir(path.join(beside,dir),{withFileTypes:true})){const name=dir?dir+'/'+entry.name:entry.name;
  if(name==='.paperclip-runtime')continue;if(entry.isDirectory())await walk(name);else if(entry.isFile())names.push(name);}};await walk('');
 await each(names,async name=>{const file=path.join(was.root,name),saved=path.join(beside,name),s=await fs.lstat(file).catch(()=>null);
  if(s&&asSaved(s,same,times.get(name))&&await lost(file,saved).catch(()=>false))found.push([file,saved,s]);});
 if(found.length){list.put=(list.put??0)+found.length;const temp=listFile+'.'+crypto.randomUUID()+'.tmp';
  await fs.writeFile(temp,JSON.stringify(list),{mode:0o600,flag:'wx',flush:true});await fs.rename(temp,listFile);}
 let left=read||list.put?0:1;
 for(const [file,saved,s] of found)try{const now=await fs.lstat(file);if(now.ino!==s.ino||now.ctimeMs!==s.ctimeMs)continue;
  const handle=await fs.open(saved);try{await handle.sync();}finally{await handle.close();}await fs.rename(saved,file);}catch{left++;}
 await each([...list.files],async file=>{if(await damaged(file,same))left++;});
 process.stdout.write(list.put&&!left?'restored':'kept');};
// A reason says that another try would end the same way.
putBack(process.argv[2],process.argv[3]).catch(()=>{process.stderr.write('remote_workspace_restore_failed: stage=put_back reason=put_back_failed');process.exitCode=1;});`;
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

/** What the look compares with: the save that the folder still equals, if it came out of this very sandbox and this run may write there. */
export function restartQuestion(workspace: { companyId: string; metadata?: Record<string, unknown> | null } | null, authority: RemoteWorkspaceAuthority | null,
  lease: Pick<EnvironmentLease, "companyId" | "environmentId" | "providerLeaseId" | "heartbeatRunId">): string {
  const place = authority?.location;
  if (!workspace || !place || workspace.companyId !== lease.companyId || authority.writerRunId !== lease.heartbeatRunId || authority.dirty
    || place.environmentId !== lease.environmentId || place.providerLeaseId !== lease.providerLeaseId) return "";
  const saved = readBoot(workspace.metadata, place)?.saved;
  return saved && saved.snapshotId === authority.snapshotId ? JSON.stringify({ root: place.remoteCwd, id: saved.id, at: saved.at, boot: saved.boot }) : "";
}

/** What this start has to do. `hurt`: put the damaged files back. Nothing is put back into work that isn't saved yet, whatever the look says. */
export function filesAfterRestart(metadata: Record<string, unknown> | null | undefined, authority: RemoteWorkspaceAuthority, look?: RestartLook): "kept" | "hurt" | "unread" | null {
  const was = readBoot(metadata, authority.location);
  if (!was || !look) return null;
  if (!look.boot || look.files === "unread") return was.turn || was.saved ? "unread" : null;
  if (authority.dirty) return was.turn && was.turn !== look.boot ? "kept" : null;
  return look.files === "hurt" ? "hurt" : null;
}

export function bootAtStart(metadata: Record<string, unknown> | null | undefined, { location, epoch }: RemoteWorkspaceAuthority, look: RestartLook | undefined, found: FilesAfterRestart | "unread" | null) {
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
  restored: "The machine restarted after your last turn and damaged some of its files: they were put back from the save made at the end of that turn, but what a save leaves out, such as `node_modules`, can still be damaged.",
  kept: "The machine restarted since your last turn began: files written in the last 30 seconds before that can be empty or incomplete, so check them before you build on them.",
};
/** One sentence for the agent, or nothing. */
export function restartNotice(metadata: Record<string, unknown> | null | undefined, place: Place): string | undefined {
  const notice = readBoot(metadata, place)?.notice;
  return notice && NOTICES[notice];
}
