export const CONVERSATION_BYTE_LIMIT = 2 * 1024 * 1024;
export const SESSION_HEAD_LIMIT = 64 * 1024;
export const CONVERSATION_FILE_LIMIT = SESSION_HEAD_LIMIT + CONVERSATION_BYTE_LIMIT;

// These programs run on the sandbox, not the server. A workspace archive must
// be safe even if its writer knows nothing about conversation files.
const temporaryDirectory = String.raw`
const fs = require('node:fs'), path = require('node:path'), tmp = require('node:os').tmpdir();
if (!path.isAbsolute(tmp)) throw Error();
const dir = path.join(fs.realpathSync(tmp), 'paperclip-earlier');
const entry = fs.lstatSync(dir, {throwIfNoEntry:false});
const foreign = !!entry && (!entry.isDirectory() || entry.uid !== process.getuid());
const ourStage = /^stage-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;`;

// Before any new work, including resumes and turns with no eligible reader.
// Only preparation creates a stage. Removing it revokes even a placement still in transit.
export const clearEarlierConversations = temporaryDirectory + String.raw`
if (foreign) process.exit(0); // Never ours, so no conversation lies in it. This turn gets none either.
const cwd = process.argv[1];
if (cwd) {
  const workspace = fs.existsSync(cwd) ? fs.realpathSync(cwd) : path.resolve(cwd);
  if (workspace === '/' || dir === workspace || dir.startsWith(workspace + '/') || workspace.startsWith(dir + '/')) process.exit(0);
}
if (entry) {
  for (const name of fs.readdirSync(dir)) if (ourStage.test(name)) fs.rmSync(path.join(dir,name), {recursive:true,force:true});
}
const stage = 'stage-' + require('node:crypto').randomUUID();
try {
  if (!entry) fs.mkdirSync(dir,{mode:0o700});
  fs.mkdirSync(path.join(dir,stage),{mode:0o700});
  process.stdout.write(stage + '\n' + path.join(dir,stage)); // its name, and where the agent will find it
} catch { /* optional file unavailable */ }`;

const conversationFile = temporaryDirectory + String.raw`
if (foreign) throw Error();
const crypto = require('node:crypto');
const [cwd, name, sha, stage] = process.argv.slice(1);
if (!/^[a-f0-9-]{36}\.jsonl$/.test(name) || !ourStage.test(stage)) throw Error();
const root = path.join(dir,stage);
if (!fs.lstatSync(root).isDirectory()) throw Error();
const file = path.join(root,name);`;

// At dispatch close only remove our own unmodified copy, not a replacement or link.
export const removeEarlierConversation = conversationFile + String.raw`
const copy = fs.lstatSync(file,{throwIfNoEntry:false});
if (copy && copy.isFile() && copy.size <= ${CONVERSATION_FILE_LIMIT} && crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex') === sha)
  fs.unlinkSync(file);
if (!fs.readdirSync(root).length) fs.rmdirSync(root);`;

export const placeEarlierConversation = conversationFile + String.raw`
const workspace = fs.realpathSync(cwd);
if (workspace === '/' || dir === workspace || dir.startsWith(workspace + '/') || workspace.startsWith(dir + '/')) throw Error();
const bytes = Buffer.from(fs.readFileSync(0,'utf8'),'base64');
if (crypto.createHash('sha256').update(bytes).digest('hex') !== sha) throw Error();
const part = path.join(root,crypto.randomUUID());
try { fs.writeFileSync(part,bytes,{flag:'wx',mode:0o600}); fs.linkSync(part,file) } finally { fs.rmSync(part,{force:true}) }
process.stdout.write(file);`;
