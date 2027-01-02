import { createHash } from "node:crypto";

/**
 * The program that seals a finished workspace archive on the agent's computer and sends it into the store.
 *
 * Everything secret (this one save's key, the signed permissions) reaches it on standard input and stays in its memory:
 * never in an argument, its environment, a file or what it prints. It prints one line of JSON made of the fields below,
 * also when it fails; no text of the store or the network is copied into it.
 *
 * It writes no file. Sealing reads the archive once for the size and checksums of the sealed file; sending reads it again
 * and encrypts the same bytes on the way out. A full disk cannot stop either, and nothing is left to clean up.
 */
export type DirectSealInput = {
  step: "seal"; archive: string; byteSize: number; sha256: string;
  /** Base64. `head` is what the sealed file starts with: the format's mark, then `iv`. */
  key: string; iv: string; aad: string; head: string; partBytes: number;
};
export type DirectSendInput = {
  step: "send"; archive: string; byteSize: number;
  key: string; iv: string; head: string; tag: string;
  parts: Array<{ number: number; start: number; end: number; url: string; headers: Record<string, string> }>;
};
export type DirectSealed = {
  ok: true; byteSize: number; sha256: string; tag: string; archiveHead: string; parts: Array<{ start: number; end: number; md5: string }>;
};
export type DirectSent = { ok: true; sent: number };
export type DirectStopped = {
  ok: false;
  /** `input_not_private`: the provider put the input where others can read it. `unreachable`: no connection to the store. `interrupted`: it broke. `refused`: the store said no. */
  reason: "input_not_private" | "archive_changed" | "unreachable" | "interrupted" | "refused" | "failed";
  status?: number; code?: string; part?: number; sent?: number;
};

const PROGRAM = String.raw`const fs=require('node:fs'),fsp=require('node:fs/promises'),crypto=require('node:crypto');
// The input has to come privately: through a pipe, or in a file without a name. Otherwise nothing is sealed or sent, so its
// key never opens anything. The name goes at once.
const named=(()=>{const s=fs.fstatSync(0);if(!s.isFile()||s.nlink===0)return false;
 try{const p=fs.readlinkSync('/proc/self/fd/0'),q=fs.lstatSync(p);if(q.ino===s.ino&&q.dev===s.dev)fs.unlinkSync(p);}catch{}return true;})();
const CHUNK=1048576,CONNECT_MS=10000,IDLE_MS=120000;
const stop=(reason,more)=>{throw Object.assign(Error(reason),{stopped:{ok:false,reason,...more}})};
const readInput=async()=>{const parts=[];for await(const part of process.stdin)parts.push(part);return JSON.parse(Buffer.concat(parts).toString('utf8'));};
const openArchive=async input=>{const file=await fsp.open(input.archive,fs.constants.O_RDONLY|fs.constants.O_NOFOLLOW),stat=await file.stat({bigint:true});
 if(!stat.isFile()||stat.size!==BigInt(input.byteSize)){await file.close();stop('archive_changed');}return {file,stat};};
async function* archiveBytes(file,from,to){const buffer=Buffer.allocUnsafe(CHUNK);
 while(from<to){const {bytesRead}=await file.read(buffer,0,Math.min(CHUNK,to-from),from);if(!bytesRead)stop('archive_changed');from+=bytesRead;yield buffer.subarray(0,bytesRead);}}
const seal=async(input,key)=>{const {file,stat}=await openArchive(input);try{
  const head=Buffer.from(input.head,'base64'),total=head.length+input.byteSize+16,cipher=crypto.createCipheriv('aes-256-gcm',key,Buffer.from(input.iv,'base64'));
  cipher.setAAD(Buffer.from(input.aad,'base64'));
  const plain=crypto.createHash('sha256'),whole=crypto.createHash('sha256'),parts=[];let md5=crypto.createHash('md5'),start=0,at=0,archiveHead;
  const add=bytes=>{whole.update(bytes);while(bytes.length){const room=start+input.partBytes-at,now=bytes.subarray(0,room);md5.update(now);at+=now.length;bytes=bytes.subarray(now.length);
   if(at===start+input.partBytes||at===total){parts.push({start,end:at,md5:md5.digest('base64')});start=at;md5=crypto.createHash('md5');}}};
  add(head);for await(const bytes of archiveBytes(file,0,input.byteSize)){archiveHead??=Buffer.from(bytes.subarray(0,10)).toString('base64');plain.update(bytes);add(cipher.update(bytes));}
  add(cipher.final());const tag=cipher.getAuthTag();add(tag);
  const after=await file.stat({bigint:true});
  if(after.size!==stat.size||after.mtimeNs!==stat.mtimeNs||after.ctimeNs!==stat.ctimeNs||plain.digest('hex')!==input.sha256||at!==total)stop('archive_changed');
  return {ok:true,byteSize:total,sha256:whole.digest('hex'),tag:tag.toString('base64'),archiveHead,parts};
 }finally{await file.close();}};
// The sealed file's bytes from start to end. GCM encrypts as counter mode from block 2 on, so any range can be made again.
async function* sealedBytes(file,input,key,start,end){const head=Buffer.from(input.head,'base64'),tag=Buffer.from(input.tag,'base64'),bodyEnd=head.length+input.byteSize;
 if(start<head.length)yield head.subarray(start,Math.min(end,head.length));
 const from=Math.max(start,head.length)-head.length,to=Math.min(end,bodyEnd)-head.length;
 if(from<to){const block=Math.floor(from/16),counter=Buffer.alloc(16);Buffer.from(input.iv,'base64').copy(counter);counter.writeUInt32BE(block+2,12);
  const cipher=crypto.createCipheriv('aes-256-ctr',key,counter);let skip=from-block*16;
  for await(const bytes of archiveBytes(file,block*16,to)){const out=cipher.update(bytes);yield skip?out.subarray(skip):out;skip=0;}}
 if(end>bodyEnd)yield tag.subarray(Math.max(0,start-bodyEnd),end-bodyEnd);}
const word=value=>typeof value==='string'&&/^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(value)?value:undefined;
const put=(part,bytes)=>new Promise((resolve,reject)=>{const url=new URL(part.url),https=url.protocol==='https:';
 if(!https&&url.protocol!=='http:')return reject(Error('protocol'));
 let connected=false,answered=false,wake=()=>{};
 const fail=error=>{wake();reject(Object.assign(Error('send'),{stopped:{ok:false,reason:connected?'interrupted':'unreachable',code:word(error?.code)}}));};
 const request=require(https?'node:https':'node:http').request(url,{method:'PUT',headers:{...part.headers,expect:'100-continue'},agent:false});
 // A request's own timeout starts only once it's connected, and a firewall can swallow the attempt without a word.
 const end=code=>request.destroy(Object.assign(Error(code),{code})),connecting=setTimeout(end,CONNECT_MS,'CONNECT_TIMEOUT');request.once('close',()=>clearTimeout(connecting));
 request.on('socket',socket=>socket.once(https?'secureConnect':'connect',()=>{connected=true;clearTimeout(connecting);request.setTimeout(IDLE_MS,()=>end('IDLE_TIMEOUT'));}));
 request.on('error',error=>{if(!answered)fail(error);});request.on('drain',()=>wake());
 request.on('response',response=>{answered=true;wake();let text='';response.setEncoding('utf8');response.on('data',piece=>{if(text.length<4096)text+=piece;});
  const done=()=>{request.destroy();if(response.statusCode===200)return resolve();
   reject(Object.assign(Error('refused'),{stopped:{ok:false,reason:'refused',status:response.statusCode,code:word(/<Code>([A-Za-z0-9_]{1,64})<\/Code>/.exec(text)?.[1])}}));};
  response.on('end',done);response.on('error',done);});
 // The store sees the permission before the folder: a refusal then costs one answer, not the whole upload. A store that
 // doesn't know the question gets the bytes after a second.
 const asked=new Promise(next=>{request.once('continue',next);request.once('response',next);request.once('error',next);request.once('socket',socket=>socket.once(https?'secureConnect':'connect',()=>setTimeout(next,1000).unref()));});
 request.flushHeaders();
 (async()=>{await asked;for await(const piece of bytes){if(answered||request.destroyed)return;if(!request.write(Buffer.from(piece)))await new Promise(next=>{wake=next;});}
  if(!answered&&!request.destroyed)request.end();})().catch(error=>{request.destroy();reject(error);});});
const send=async(input,key)=>{const {file}=await openArchive(input);let sent=0;try{
  for(const part of input.parts){try{await put(part,sealedBytes(file,input,key,part.start,part.end));}
   catch(error){if(error.stopped)Object.assign(error.stopped,{part:part.number,sent});throw error;}sent++;}
  return {ok:true,sent};}finally{await file.close();}};
(async()=>{if(named)stop('input_not_private');const input=await readInput(),key=Buffer.from(input.key,'base64');input.key=undefined;
 try{return await (input.step==='seal'?seal:send)(input,key);}finally{key.fill(0);}
})().catch(error=>error?.stopped??{ok:false,reason:'failed',code:word(error?.code)}).then(answer=>process.stdout.write(JSON.stringify(answer)));`;

export function directSaveProgram(): string { return PROGRAM; }

const stopReasons = ["input_not_private", "archive_changed", "unreachable", "interrupted", "refused", "failed"] as const;
const count = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

/** Keeps only the fields and forms above: the line comes from the agent's computer, and parts of it reach the server's log. */
export function readDirectAnswer(stdout: string, step: "seal"): DirectSealed | DirectStopped;
export function readDirectAnswer(stdout: string, step: "send"): DirectSent | DirectStopped;
export function readDirectAnswer(stdout: string, step: "seal" | "send"): DirectSealed | DirectSent | DirectStopped {
  let value: Record<string, unknown> = {};
  try { value = JSON.parse(stdout) as Record<string, unknown> ?? {}; } catch { return { ok: false, reason: "failed", code: "unreadable_answer" }; }
  if (value.ok === true && step === "send" && count(value.sent)) return { ok: true, sent: value.sent };
  if (value.ok === true && step === "seal" && count(value.byteSize) && typeof value.sha256 === "string" && /^[a-f0-9]{64}$/.test(value.sha256)
    && typeof value.tag === "string" && /^[A-Za-z0-9+/]{22}==$/.test(value.tag)
    && typeof value.archiveHead === "string" && /^[A-Za-z0-9+/]{14}==$/.test(value.archiveHead) && Array.isArray(value.parts)) {
    const parts = value.parts as Array<Record<string, unknown> | null>;
    if (parts.every(part => part && count(part.start) && count(part.end) && typeof part.md5 === "string" && /^[A-Za-z0-9+/]{22}==$/.test(part.md5))) {
      return { ok: true, byteSize: value.byteSize, sha256: value.sha256, tag: value.tag, archiveHead: value.archiveHead,
        parts: parts.map(part => ({ start: part!.start as number, end: part!.end as number, md5: part!.md5 as string })) };
    }
  }
  const word = typeof value.code === "string" && /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(value.code) ? value.code : undefined;
  return { ok: false, reason: stopReasons.find(reason => reason === value.reason) ?? "failed", ...(word ? { code: word } : {}),
    ...(count(value.status) && value.status >= 100 && value.status <= 599 ? { status: value.status } : {}),
    ...(count(value.part) ? { part: value.part } : {}), ...(count(value.sent) ? { sent: value.sent } : {}) };
}

/**
 * Which packing program made a save: the archive helper and this one. Whenever either changes, every save is opened
 * again for a day, and a company whose way was closed after a bad save gets it back.
 */
export function packingProgramDigest(archiveScript: string): string {
  return createHash("sha256").update(JSON.stringify([archiveScript, PROGRAM])).digest("hex").slice(0, 16);
}
