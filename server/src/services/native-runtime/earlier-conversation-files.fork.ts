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
if (entry && (!entry.isDirectory() || entry.uid !== process.getuid())) throw Error();`;

// Before any new work, including resumes and turns with no eligible reader.
// Remove partial writes too. rm does not follow links inside the directory.
export const clearEarlierConversations = temporaryDirectory + String.raw`
if (entry) {
  const cwd = process.argv[1];
  if (cwd && fs.existsSync(cwd)) {
    const workspace = fs.realpathSync(cwd);
    if (dir === workspace || workspace.startsWith(dir + '/')) throw Error();
  }
  for (const name of fs.readdirSync(dir)) fs.rmSync(path.join(dir,name), {recursive:true,force:true});
}`;

const conversationFile = temporaryDirectory + String.raw`
const crypto = require('node:crypto');
const [cwd, name, sha] = process.argv.slice(1);
if (!/^[a-f0-9-]{36}\.jsonl$/.test(name)) throw Error();
const file = path.join(dir,name);`;

// At dispatch close only remove our own unmodified copy, not a replacement or link.
export const removeEarlierConversation = conversationFile + String.raw`
const copy = fs.lstatSync(file,{throwIfNoEntry:false});
if (copy && copy.isFile() && copy.size <= ${CONVERSATION_FILE_LIMIT} && crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex') === sha)
  fs.unlinkSync(file);`;

export const placeEarlierConversation = conversationFile + String.raw`
const workspace = fs.realpathSync(cwd);
if (workspace === '/' || dir === workspace || dir.startsWith(workspace + '/') || workspace.startsWith(dir + '/')) throw Error();
const bytes = Buffer.from(fs.readFileSync(0,'utf8'),'base64');
if (crypto.createHash('sha256').update(bytes).digest('hex') !== sha) throw Error();
if (!entry) fs.mkdirSync(dir,{mode:0o700});
else fs.chmodSync(dir,0o700);
const part = path.join(dir,crypto.randomUUID());
try { fs.writeFileSync(part,bytes,{flag:'wx',mode:0o600}); fs.linkSync(part,file) } finally { fs.rmSync(part,{force:true}) }
process.stdout.write(file);`;
