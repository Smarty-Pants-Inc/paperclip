import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openWorkspaceSnapshotSecret, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";
import type { StorageService } from "../storage/types.js";

/**
 * Opens a save that the agent's computer packed, sealed and sent by itself, and compares every file in it with the list
 * that the save is bound to. The server never saw such a file, so it is a stranger's: a process of its own opens it.
 *
 * That process can't read or write any file, start a program, load an add-on or see the server's environment (Node's
 * permission model), and as root it gives up its user first. It gets one thing on standard input: a permission to read
 * this one object for five minutes, with this one save's key. It starts in an empty folder and writes nothing there
 * either: the files pass through its memory one piece at a time. Size, number of files, memory and time are limited, and
 * it refuses every path and link that a restore would have to refuse.
 */
const LIMITS = { entries: 500_000, manifestBytes: 64 * 1024 ** 2, expandedBytes: 64 * 1024 ** 3, idleMs: 60_000, memoryMb: 1024 };
const READ_PERMISSION_SECONDS = 300;
/** Node's permission model without any exception: no files, child processes, worker threads or add-ons. */
export const WITHOUT_RIGHTS = ["--permission", "--no-warnings"] as const;

export type OpenedSave = { outcome: "opened"; files: number; bytes: number }
  /** The save is bad: it can't be restored, or holds something else than its list says. */
  | { outcome: "refused"; reason: string }
  /** Nobody can say: the store didn't answer, or the process couldn't run. */
  | { outcome: "unknown"; reason: string };

const PROGRAM = String.raw`const crypto=require('node:crypto'),zlib=require('node:zlib');
const refuse=reason=>{throw Object.assign(Error(reason),{refused:reason})},unknown=reason=>{throw Object.assign(Error(reason),{unknown:reason})};
const safePath=value=>typeof value==='string'&&value.length>0&&value.length<=4096&&!value.includes('\\')&&!/[\u0000-\u001f\u007f]/u.test(value)&&!value.startsWith('/')
 &&value.split('/').every(part=>part!==''&&part!=='.'&&part!=='..'&&Buffer.byteLength(part)<=255);
const safeLink=(relative,target)=>{if(typeof target!=='string'||!target||target.includes('\\')||/[\u0000-\u001f\u007f]/u.test(target)||target.startsWith('/'))return false;
 let depth=relative.split('/').length-1;for(const part of target.split('/')){if(part===''||part==='.')continue;depth+=part==='..'?-1:1;if(depth<0)return false;}return true;};
const readInput=async()=>{const parts=[];for await(const part of process.stdin)parts.push(part);return JSON.parse(Buffer.concat(parts).toString('utf8'));};
const open=input=>new Promise((resolve,reject)=>{const url=new URL(input.url),request=require(url.protocol==='https:'?'node:https':'node:http').get(url,{agent:false},resolve);
 request.setTimeout(input.limits.idleMs,()=>request.destroy(Error('idle')));request.on('error',()=>reject(Object.assign(Error('store'),{unknown:'store_unreachable'})));});
// The opened bytes, in order. Nothing counts until the end has been reached: only then the seal and all sums are known.
async function* opened(input,response){const magic=Buffer.from(input.magic,'base64'),headBytes=magic.length+12,stored=crypto.createHash('sha256'),plain=crypto.createHash('sha256');
 let size=0,plainSize=0,head=Buffer.alloc(0),held=Buffer.alloc(0),decipher;const key=Buffer.from(input.key,'base64');input.key=undefined;
 try{for await(let bytes of response){size+=bytes.length;if(size>input.byteSize)refuse('object_size_mismatch');stored.update(bytes);
   if(!decipher){head=Buffer.concat([head,bytes]);if(head.length<headBytes)continue;if(!head.subarray(0,magic.length).equals(magic))refuse('ciphertext_header_invalid');
    decipher=crypto.createDecipheriv('aes-256-gcm',key,head.subarray(magic.length,headBytes));decipher.setAAD(Buffer.from(input.aad,'base64'));bytes=head.subarray(headBytes);}
   held=Buffer.concat([held,bytes]);if(held.length<=16)continue;const out=decipher.update(held.subarray(0,held.length-16));held=Buffer.from(held.subarray(held.length-16));
   plain.update(out);plainSize+=out.length;yield out;}
 }catch(error){if(error.refused)throw error;unknown('store_interrupted');}finally{key.fill(0);}
 if(size!==input.byteSize||!decipher||held.length!==16)refuse('object_size_mismatch');
 if(stored.digest('hex')!==input.sha256)refuse('object_hash_mismatch');
 decipher.setAuthTag(held);try{decipher.final();}catch{refuse('authentication_failed');}
 if(plain.digest('hex')!==input.plaintextSha256||plainSize!==input.plaintextBytes)refuse('plaintext_hash_mismatch');}
const reader=source=>{let left=Buffer.alloc(0),position=0;const more=async()=>{const next=await source.next();if(next.done)return false;left=next.value;return true;};
 // Hands over exactly count bytes piece by piece.
 const pieces=async function*(count){while(count>0){if(!left.length&&!await more())refuse('truncated');const piece=left.subarray(0,count);left=left.subarray(piece.length);position+=piece.length;count-=piece.length;if(piece.length)yield piece;}};
 return {pieces,position:()=>position,take:async count=>{const all=[];for await(const piece of pieces(count))all.push(Buffer.from(piece));return Buffer.concat(all,count);},
  end:async()=>{if(left.length)refuse('size_mismatch');while(await more())if(left.length)refuse('size_mismatch');}};};
async function* inflated(source,stored,size){const inflate=zlib.createInflateRaw({chunkSize:262144});let failed;
 const feeding=(async()=>{for await(const piece of source.pieces(stored))if(!inflate.write(Buffer.from(piece)))await new Promise(next=>{inflate.once('drain',next);inflate.once('close',next);});inflate.end();})().catch(error=>{failed=error;inflate.destroy();});
 let made=0;try{for await(const piece of inflate){made+=piece.length;if(made>size)refuse('file_size_exceeded');yield piece;}if(inflate.bytesWritten!==stored)refuse('file_hash_mismatch');}
 catch(error){if(failed)throw failed;if(/^Z_/.test(String(error.code)))refuse('file_hash_mismatch');throw error;}finally{inflate.destroy();await feeding;}}
const check=async input=>{const response=await open(input);if(response.statusCode!==200){response.destroy();unknown(response.statusCode===404?'object_missing':'store_refused');}
 const source=reader(opened(input,response)),head=await source.take(10),mark=head.subarray(0,6).toString('latin1');if(mark!=='PCWS1\n'&&mark!=='PCWS2\n')refuse('invalid_header');
 const compressed=mark==='PCWS2\n';if(compressed!==input.compressed)refuse('format_mismatch');
 const size=head.readUInt32BE(6);if(size>input.limits.manifestBytes)refuse('manifest_too_large');const bytes=await source.take(size);
 if(crypto.createHash('sha256').update(bytes).digest('hex')!==input.manifestDigest)refuse('manifest_mismatch');
 let list;try{list=JSON.parse(bytes.toString('utf8'));}catch{refuse('manifest_mismatch');}
 // A restore writes the list anew before it takes this sum. A list in other words, or with a key twice, would pass here and fail there.
 if(crypto.createHash('sha256').update(JSON.stringify(list)).digest('hex')!==input.manifestDigest)refuse('manifest_mismatch');
 if(!list||list.schema!=='paperclip.remote-workspace-archive.v1'||!Array.isArray(list.entries))refuse('manifest_mismatch');if(list.entries.length>input.limits.entries)refuse('entry_limit');
 const kinds=new Map(),files=[];let total=0;for(const entry of list.entries){if(!entry||!safePath(entry.path)||kinds.has(entry.path))refuse('invalid_entry');
  const slash=entry.path.lastIndexOf('/');if(slash>=0&&kinds.get(entry.path.slice(0,slash))!=='directory')refuse('invalid_parent');
  if(entry.type==='file'){if(!Number.isSafeInteger(entry.size)||entry.size<0||!/^[a-f0-9]{64}$/.test(entry.sha256??''))refuse('invalid_file');total+=entry.size;files.push(entry);}
  else if(entry.type==='symlink'){if(!safeLink(entry.path,entry.target))refuse('unsafe_symlink');}else if(entry.type!=='directory')refuse('invalid_type');
  if(entry.type!=='symlink'&&(!Number.isInteger(entry.mode)||entry.mode<0||entry.mode>0o777))refuse('invalid_mode');kinds.set(entry.path,entry.type);}
 if(!Number.isSafeInteger(total)||total>input.limits.expandedBytes)refuse('expanded_too_large');
 const rows=compressed?await source.take(8+7*files.length):null;if(rows&&rows.readBigUInt64BE(0)!==BigInt(total))refuse('size_mismatch');
 for(const [index,entry] of files.entries()){const deflated=rows?rows[8+7*index]===1:false,stored=rows?rows.readUIntBE(9+7*index,6):entry.size;
  if(rows&&(rows[8+7*index]>1||(deflated?!stored||!entry.size:stored!==entry.size)))refuse('invalid_file');
  const hash=crypto.createHash('sha256');let made=0;for await(const piece of deflated?inflated(source,stored,entry.size):source.pieces(stored)){hash.update(piece);made+=piece.length;}
  if(made!==entry.size||hash.digest('hex')!==entry.sha256)refuse('file_hash_mismatch');}
 await source.end();return {outcome:'opened',files:files.length,bytes:total};};
readInput().then(check).catch(error=>error?.refused?{outcome:'refused',reason:error.refused}:{outcome:'unknown',reason:error?.unknown??'process_failed'})
 .then(answer=>process.stdout.write(JSON.stringify(answer),()=>process.exit(0)));`;

/** 1 minute, and a second for every 4 MiB, up to half an hour. */
const timeLimitMs = (byteSize: number) => Math.min(30 * 60_000, 60_000 + Math.ceil(byteSize / (4 * 1024 ** 2)) * 1_000);

export async function openSaveApart(storage: StorageService, ref: WorkspaceSnapshotRef, options: {
  signal?: AbortSignal; limits?: Partial<typeof LIMITS>; timeLimitMs?: number;
} = {}): Promise<OpenedSave> {
  options.signal?.throwIfAborted();
  if (!storage.presignGetObject) return { outcome: "unknown", reason: "store_unsupported" };
  const { memoryMb, ...limits } = { ...LIMITS, ...options.limits };
  const secret = await openWorkspaceSnapshotSecret(ref);
  const permission = await storage.presignGetObject(ref.companyId, ref.objectKey, { expiresInSeconds: READ_PERMISSION_SECONDS });
  const input = JSON.stringify({ url: permission.url, ...secret, byteSize: ref.byteSize, sha256: ref.sha256, manifestDigest: ref.manifestDigest,
    compressed: ref.format !== undefined, limits });
  const folder = await mkdtemp(path.join(os.tmpdir(), "pc-save-opener-"));
  try {
    return await new Promise<OpenedSave>(resolve => {
      const root = process.getuid?.() === 0;
      const child = spawn(process.execPath, [...WITHOUT_RIGHTS, `--max-old-space-size=${memoryMb}`, "-e", PROGRAM], {
        cwd: folder, stdio: ["pipe", "pipe", "ignore"], ...(root ? { uid: 65534, gid: 65534 } : {}),
        // Nothing of the server's environment. A store with a certificate of its own needs the operator's authority file.
        env: process.env.NODE_EXTRA_CA_CERTS ? { NODE_EXTRA_CA_CERTS: process.env.NODE_EXTRA_CA_CERTS } : {} });
      let text = "", stopped: OpenedSave | null = null;
      const stop = (reason: OpenedSave) => { stopped ??= reason; child.kill("SIGKILL"); };
      const timer = setTimeout(() => stop({ outcome: "refused", reason: "time_limit" }), options.timeLimitMs ?? timeLimitMs(ref.byteSize));
      const abort = () => stop({ outcome: "unknown", reason: "cancelled" });
      options.signal?.addEventListener("abort", abort, { once: true });
      child.stdout.setEncoding("utf8").on("data", piece => { if (text.length < 4096) text += piece; });
      child.stdin.on("error", () => undefined).end(input);
      const settle = (answer: OpenedSave) => { clearTimeout(timer); options.signal?.removeEventListener("abort", abort); resolve(answer); };
      child.once("error", () => settle({ outcome: "unknown", reason: "process_failed" }));
      child.once("close", (_code, signal) => settle(stopped ?? readAnswer(text, signal)));
    });
  } finally { await rm(folder, { recursive: true, force: true }); }
}

/** The process handled a stranger's file, so its answer is read as a stranger's too. */
function readAnswer(text: string, signal: NodeJS.Signals | null): OpenedSave {
  let value: { outcome?: unknown; reason?: unknown; files?: unknown; bytes?: unknown } | null = null;
  try { value = JSON.parse(text); } catch { value = null; }
  if (value?.outcome === "opened" && Number.isSafeInteger(value.files) && Number.isSafeInteger(value.bytes)) {
    return { outcome: "opened", files: value.files as number, bytes: value.bytes as number };
  }
  const reason = typeof value?.reason === "string" && /^[a-z_]{1,40}$/.test(value.reason) ? value.reason : null;
  if (reason && (value?.outcome === "refused" || value?.outcome === "unknown")) return { outcome: value.outcome, reason };
  // Out of memory ends the process with this signal: the save asks for more than it may.
  return signal === "SIGABRT" ? { outcome: "refused", reason: "memory_limit" } : { outcome: "unknown", reason: "process_failed" };
}
