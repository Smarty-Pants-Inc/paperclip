export const CONVERSATION_BYTE_LIMIT = 2 * 1024 * 1024;
export const SESSION_HEAD_LIMIT = 64 * 1024;
export const CONVERSATION_FILE_LIMIT = SESSION_HEAD_LIMIT + CONVERSATION_BYTE_LIMIT;

// Run at dispatch close, and again when preparing Git exclusions in case the line broke
// a second time. Only remove our own unmodified copy, not a replacement or a link.
export const removeEarlierConversation = String.raw`
{
  const fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
  const dir = path.join(process.argv[1],'.paperclip','earlier-conversations');
  const ignore = path.join(dir,'.gitignore');
  try {
    const s = fs.lstatSync(ignore);
    if (s.isFile() && s.size < 160 && fs.realpathSync(dir) === dir) {
      const receipt = /^\*\n# temporary conversation ([a-f0-9-]{36}\.jsonl) ([a-f0-9]{64})\n$/.exec(fs.readFileSync(ignore,'utf8'));
      if (receipt && (!process.argv[2] || process.argv[2] === receipt[1])) {
        const file = path.join(dir,receipt[1]), entry = fs.lstatSync(file,{throwIfNoEntry:false});
        if (entry && entry.isFile() && entry.size <= ${CONVERSATION_FILE_LIMIT} && crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex') === receipt[2])
          fs.unlinkSync(file);
        if (!fs.existsSync(file) && fs.readdirSync(dir).length === 1) fs.unlinkSync(ignore);
      }
    }
  } catch { /* absent or not ours */ }
}`;

// Same self-ignoring directory as instructionGitExcludeProgram, never edit a repo-supplied gitdir.
export const placeEarlierConversation = String.raw`
const fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const [cwd, name, sha] = process.argv.slice(1);
const bytes = Buffer.from(fs.readFileSync(0,'utf8'),'base64');
if (crypto.createHash('sha256').update(bytes).digest('hex') !== sha) throw Error();
let dir = cwd;
for (const part of ['.paperclip', 'earlier-conversations']) {
  dir = path.join(dir,part);
  try { fs.mkdirSync(dir,{mode:0o700}) } catch(e) { if(e.code !== 'EEXIST') throw e }
  if (!fs.lstatSync(dir).isDirectory() || fs.realpathSync(dir) !== dir) throw Error();
}
const file = path.join(dir,name), ignore = path.join(dir,'.gitignore');
if (fs.lstatSync(file,{throwIfNoEntry:false})) throw Error();
fs.writeFileSync(ignore,'*\n# temporary conversation '+name+' '+sha+'\n',{flag:'wx',mode:0o600});
// A deleted tracked file would not be ignored even here.
if (fs.existsSync(path.join(cwd,'.git'))) require('node:child_process').execFileSync('git',
  ['-c','core.fsmonitor=false','check-ignore','-q','--',file], { cwd, stdio:'ignore' });
const tmp = path.join(dir,crypto.randomUUID());
try { fs.writeFileSync(tmp,bytes,{flag:'wx',mode:0o600}); fs.linkSync(tmp,file) } finally { fs.rmSync(tmp,{force:true}) }
process.stdout.write('placed');`;
