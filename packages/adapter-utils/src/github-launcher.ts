import { isAbsolute } from "node:path";

/** Standalone source for local, SSH, and sandbox runtimes. No secrets in files. */
export function githubLauncherSource(options: { brokerFile?: boolean; interpreterPath?: string; anonymous?: boolean } = {}): string {
  if (options.interpreterPath !== undefined && (typeof options.interpreterPath !== "string"
    || !isAbsolute(options.interpreterPath) || /[\s\0]/u.test(options.interpreterPath))) {
    throw new Error("GitHub launcher interpreter must be an absolute path without whitespace");
  }
  // A controller restart stops a task's broker while its provider keeps running,
  // then publishes a replacement to broker.json. Only that file can change, so
  // only broker-file launchers wait for it; an inherited URL never recovers.
  const brokerRecoveryMs = options.brokerFile ? 60_000 : 0;
  const anonymousLauncher = options.anonymous === true;
  return String.raw`#!${options.interpreterPath ?? "/usr/bin/env node"}
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { spawn, spawnSync } = require('node:child_process');
// A local git command runs with this launcher as GIT_ASKPASS. Git asks it only
// when no credential helper answers a request, for example when it fetches a
// blob that a blobless clone left at a private origin. Git passes one prompt.
const askpassPrompt = process.env.PAPERCLIP_GITHUB_OPERATION_ACTIVE === 'local' && process.argv.length === 3
  ? /^(Username|Password) for '([^']+)': $/.exec(process.argv[2]) : null;
// Only GitHub over HTTPS gets an answer. A GitHub username needs no broker answer.
const askpassUrl = askpassPrompt ? (() => { try { return new URL(askpassPrompt[2]); } catch { return null; } })() : null;
const askpassGitHub = Boolean(askpassUrl && askpassUrl.protocol === 'https:'
  && ['github.com', 'www.github.com'].includes(askpassUrl.hostname) && !askpassUrl.port);
// A PATH shim can capture this launcher's absolute path and call it again.
// Reject that cycle before resolving another executable or capturing authority.
// Only a prompt from a local operation, which holds no credential, may continue.
if (process.env.PAPERCLIP_GITHUB_OPERATION_ACTIVE && !askpassPrompt) {
  process.stderr.write('Paperclip: GitHub launcher_recursion_rejected.\n');
  process.exit(126);
}
const directory = path.dirname(fs.realpathSync(process.argv[1]));
const program = path.basename(process.argv[1]);
const originalPath = (process.env.PATH || '').split(path.delimiter).filter(p => {
  try { return fs.realpathSync(p) !== directory; } catch { return true; }
});
const executable = originalPath.map(p => path.join(p, program)).find(p => {
  try { fs.accessSync(p, fs.constants.X_OK); return fs.statSync(p).isFile(); } catch { return false; }
});
if (!['git', 'gh'].includes(program) || !executable) {
  process.stderr.write('Paperclip: requested GitHub command is not installed.\n');
  process.exit(127);
}
const localGitCommands = new Set(['init', 'status', 'add', 'config', 'rev-parse', 'log', 'diff', 'diff-files', 'write-tree', 'show', 'branch', 'checkout', 'switch', 'restore', 'reset', 'rm', 'mv', 'worktree', 'grep', 'blame', 'describe', 'ls-files', 'ls-tree', 'cat-file', 'rev-list', 'merge-base', 'show-ref', 'for-each-ref', 'symbolic-ref', 'check-ignore', 'version', 'help']);
const gitValueOptions = ['-C', '-c', '--git-dir', '--work-tree', '--namespace', '--config-env', '--super-prefix', '--attr-source'];
const gitFlagOptions = ['-p', '-P', '--paginate', '--no-pager', '--bare', '--no-replace-objects', '--no-lazy-fetch', '--no-optional-locks', '--no-advice', '--literal-pathspecs', '--glob-pathspecs', '--noglob-pathspecs', '--icase-pathspecs'];
const localGhCommands = new Set(['--version', '--help', '-h', 'version', 'help']);
function isLocalCommand(args) {
  if (program === 'gh') return args.length > 0 && localGhCommands.has(args[0]);
  if (program !== 'git') return false;
  for (let index = 0; index < args.length; index++) {
    const arg = args[index];
    if (gitValueOptions.includes(arg)) { index += 1; continue; }
    if (gitValueOptions.some(option => arg.startsWith(option + '='))) continue;
    if (gitFlagOptions.includes(arg)) continue;
    return arg === '--version' || arg === '--help' || localGitCommands.has(arg);
  }
  return false;
}
// With a Paperclip GitHub connection, repositories are created and forked
// through its tools so access rules, approvals, owner defaults and audit apply.
const connectorRepositoryTools = new Map([['create', 'create_repository'], ['new', 'create_repository'], ['fork', 'fork_repository']]);
function connectorRepositoryTool(args) {
  if (program !== 'gh' || args[0] !== 'repo' || args.includes('--help') || args.includes('-h')) return null;
  return connectorRepositoryTools.get(args[1]) || null;
}
// The local operation that set GIT_ASKPASS serves its password, so one
// operation asks the broker at most once however many objects Git fetches.
function askOperation(socketPath) {
  return new Promise(resolve => {
    let answer = '';
    const socket = require('node:net').connect(socketPath, () => socket.end('password'));
    socket.setEncoding('utf8');
    socket.on('data', chunk => { answer += chunk; });
    socket.once('error', () => resolve(null));
    socket.once('close', hadError => { if (!hadError) resolve(answer); });
  });
}
async function main() {
  if (askpassPrompt) {
    if (!askpassGitHub) { process.exitCode = 1; return; }
    if (askpassPrompt[1] === 'Username') { process.stdout.write('x-access-token\n'); return; }
    const answer = process.env.PAPERCLIP_GITHUB_ASKPASS_SOCKET ? await askOperation(process.env.PAPERCLIP_GITHUB_ASKPASS_SOCKET) : null;
    if (answer !== null) {
      if (answer && !/[\r\n]/.test(answer)) process.stdout.write(answer + '\n');
      else process.exitCode = 1;
      return;
    }
  }
  let env = { ...process.env };
  const anonymousLauncher = ${anonymousLauncher ? 'true' : 'false'};
  let brokerAnonymous = false;
${options.brokerFile ? String.raw`
  delete env.PAPERCLIP_API_URL;
  delete env.PAPERCLIP_API_KEY;
  delete env.PAPERCLIP_GITHUB_BRIDGE_TOKEN;
  env.PAPERCLIP_GITHUB_BROKER_URL = '';
  env.PAPERCLIP_GITHUB_BROKER_TOKEN = '';
  // An unreadable file (for example during a rewrite) keeps the last location.
  // Only a missing file, or one without a usable broker, means the task's access ended.
  const readBroker = () => {
    let broker;
    try { broker = JSON.parse(fs.readFileSync(path.join(directory, 'broker.json'), 'utf8')); }
    catch (error) {
      if (error && error.code === 'ENOENT') { brokerAnonymous = false; return 'absent'; }
      return 'unreadable';
    }
    // A failed replacement bridge publishes empty values without anonymous: true.
    if (!broker || typeof broker.url !== 'string' || typeof broker.token !== 'string' || !broker.url || !broker.token) {
      brokerAnonymous = Boolean(broker && broker.anonymous === true);
      return 'absent';
    }
    brokerAnonymous = false;
    env.PAPERCLIP_GITHUB_BROKER_URL = broker.url;
    env.PAPERCLIP_GITHUB_BROKER_TOKEN = broker.token;
    return 'present';
  };
  readBroker();
` : String.raw`
  const readBroker = () => 'present';
`}
  const diagnostic = (code) => process.stderr.write('Paperclip: GitHub ' + code + '; continuing without managed credentials.\n');
  let connected = false;
  let localOperation = false;
  let closeAskpass = () => {};
  let credentialInput;
  const configRoot = env.GH_CONFIG_DIR || os.tmpdir();
  // A missing/unwritable scratch directory must not break local Git. The
  // fallback deliberately cannot load the host's gh authentication files.
  let configDirectory = path.join(directory, 'unavailable-gh-config');
  let configReady = false;
  let authorReady = false;
  try {
    fs.mkdirSync(configRoot, { recursive: true, mode: 0o700 });
    configDirectory = fs.mkdtempSync(path.join(configRoot, 'paperclip-github-operation-'));
    fs.chmodSync(configDirectory, 0o700);
    configReady = true;
    process.once('exit', () => { try { fs.rmSync(configDirectory, { recursive: true, force: true }); } catch {} });
    fs.writeFileSync(path.join(configDirectory, 'gitconfig'), '[user]\n\tname = Paperclip\n\temail = noreply@paperclip.ing\n', { mode: 0o600 });
    authorReady = true;
  } catch { diagnostic('configuration_directory_unavailable'); }
  {
    for (const key of Object.keys(env)) {
      if (key === 'GIT_AUTHOR_DATE' || key === 'GIT_COMMITTER_DATE') continue;
      if (/^(GH_TOKEN|GITHUB_TOKEN|GH_ENTERPRISE_TOKEN|GITHUB_ENTERPRISE_TOKEN|PAPERCLIP_GIT_(TOKEN|REPOSITORY)|GIT_AUTHOR_.*|GIT_COMMITTER_.*|GIT_CONFIG_.*|GIT_ASKPASS|SSH_ASKPASS|SSH_AUTH_SOCK|GIT_SSH.*)$/.test(key)) delete env[key];
    }
    Object.assign(env, {
      GH_CONFIG_DIR: configDirectory, SSH_AUTH_SOCK: '',
      GIT_CONFIG_GLOBAL: authorReady ? path.join(configDirectory, 'gitconfig') : '/dev/null', GIT_CONFIG_SYSTEM: '/dev/null',
      GIT_TERMINAL_PROMPT: '0',
      GIT_CONFIG_COUNT: '5', GIT_CONFIG_KEY_0: 'credential.helper', GIT_CONFIG_VALUE_0: '',
      GIT_CONFIG_KEY_1: 'url.https://github.com/.insteadOf', GIT_CONFIG_VALUE_1: 'git@github.com:',
      GIT_CONFIG_KEY_2: 'url.https://github.com/.insteadOf', GIT_CONFIG_VALUE_2: 'ssh://git@github.com/',
      GIT_CONFIG_KEY_3: 'core.askPass', GIT_CONFIG_VALUE_3: '',
      GIT_CONFIG_KEY_4: 'user.useConfigOnly', GIT_CONFIG_VALUE_4: 'true',
    });
    const base = env.PAPERCLIP_GITHUB_BROKER_URL || env.PAPERCLIP_API_URL;
    const args = process.argv.slice(2);
    const normalizeRepo = value => {
      if (typeof value !== 'string') return undefined;
      const repo = value.replace(/^github\.com\//i, '').replace(/^git@(?:www\.)?github\.com:/i, '')
        .replace(/^(?:https?|ssh):\/\/(?:git@)?(?:www\.)?github\.com(?::\d+)?\//i, '')
        .replace(/\.git\/?$/i, '').replace(/\/$/, '');
      return /^[a-z0-9][a-z0-9-]*\/[a-z0-9_.-]+$/i.test(repo) ? repo.toLowerCase() : undefined;
    };
    const refuseTarget = () => {
      process.stderr.write('Paperclip: GitHub repository_target_required; supply a supported repository target, not an implicit origin. GraphQL must use the connection tools.\n');
      process.exit(1);
    };
    // Git credential descriptions belong to the request, never the checkout origin.
    let commandIndex = 0;
    if (program === 'git') for (; commandIndex < args.length; commandIndex++) {
      const arg = args[commandIndex];
      if (gitValueOptions.includes(arg)) { commandIndex++; continue; }
      if (gitValueOptions.some(option => arg.startsWith(option + '=')) || gitFlagOptions.includes(arg)) continue;
      break;
    }
    const credentialFill = program === 'git' && args[commandIndex] === 'credential' && args[commandIndex + 1] === 'fill';
    let credentialRepository;
    if (credentialFill) {
      credentialInput = fs.readFileSync(0, 'utf8');
      const fields = Object.fromEntries(credentialInput.split(/\r?\n/).filter(Boolean).map(line => {
        const equal = line.indexOf('=');
        return [line.slice(0, equal), line.slice(equal + 1)];
      }));
      credentialRepository = normalizeRepo(fields.path);
      if (fields.protocol !== 'https' || !/^(?:www\.)?github\.com$/i.test(fields.host || '') || !credentialRepository) refuseTarget();
    }
    const repositoryHint = () => {
      if (credentialFill) return credentialRepository;
      const git = program === 'git' ? executable : originalPath.map(p => path.join(p, 'git')).find(p => {
        try { fs.accessSync(p, fs.constants.X_OK); return fs.statSync(p).isFile(); } catch { return false; }
      });
      const prefix = [];
      let commandIndex = 0;
      if (program === 'git') for (; commandIndex < args.length; commandIndex++) {
        const arg = args[commandIndex];
        if (gitValueOptions.includes(arg)) { prefix.push(arg, args[++commandIndex]); continue; }
        if (gitValueOptions.some(option => arg.startsWith(option + '=')) || gitFlagOptions.includes(arg)) { prefix.push(arg); continue; }
        break;
      }
      const remoteRepository = () => {
        if (!git) return undefined;
        const command = program === 'git' ? args[commandIndex] : '';
        let remote = 'origin';
        if (['fetch', 'push', 'pull'].includes(command)) for (let index = commandIndex + 1; index < args.length; index++) {
          const arg = args[index];
          if (['-o', '--push-option', '--receive-pack', '--upload-pack', '--exec', '--depth', '--shallow-since', '--shallow-exclude', '--deepen', '--jobs', '-j'].includes(arg)) { index++; continue; }
          if (arg === '--repo') { remote = args[index + 1]; break; }
          if (arg.startsWith('--repo=')) { remote = arg.slice(7); break; }
          if (arg === '--' || arg.startsWith('-')) continue;
          remote = arg; break;
        }
        const result = spawnSync(git, [...prefix, 'remote', 'get-url', ...(command === 'push' ? ['--push'] : []), remote], { env, encoding: 'utf8', timeout: 2000, maxBuffer: 65536 });
        return result.status === 0 ? normalizeRepo(result.stdout.trim()) : undefined;
      };
      if (program === 'gh') {
        let explicitRepository, urlRepository;
        // gh search and gh repo list: every flag takes a value except these switches. An argument
        // that gh reads as another flag's value (--label --repo=x) is never read as -R or --repo.
        const switches = args[0] === 'search' ? ['--archived', '--draft', '--include-prs', '--locked', '--merge', '--merged',
          '--no-assignee', '--no-label', '--no-milestone', '--no-project', '-w', '--web', '-h', '--help']
          : args[0] === 'repo' && args[1] === 'list' ? ['--archived', '--fork', '--no-archived', '--source', '-h', '--help'] : null;
        const flagValues = new Set();
        if (switches) for (let index = 2; index < args.length && args[index] !== '--'; index++) {
          const arg = args[index];
          if (arg.startsWith('-') && arg !== '-' && !arg.includes('=') && !switches.includes(arg) && (arg.startsWith('--') || arg.length === 2)) flagValues.add(++index);
        }
        for (let index = 0; index < args.length && args[index] !== '--'; index++) {
          const arg = args[index];
          if (flagValues.has(index)) continue;
          if (arg === '-R' || arg === '--repo' || arg.startsWith('--repo=') || /^-R./.test(arg)) {
            const value = arg === '-R' || arg === '--repo' ? args[++index] : arg.slice(arg.startsWith('--') ? 7 : 2);
            explicitRepository = normalizeRepo(value) || refuseTarget();
          }
        }
        if (explicitRepository) return explicitRepository;
        // URLs are targets regardless of command-specific option arity. In gh search a URL is
        // text to search for, not a target: the owner it names comes from the search below.
        if (args[0] !== 'search') for (const value of args) if (/^https?:\/\/(?:www\.)?github\.com(?::\d+)?(?:\/|$)/i.test(value)) {
          let url;
          try { url = new URL(value); } catch { refuseTarget(); }
          const segments = url.pathname.split('/').slice(1), owner = segments[0].toLowerCase();
          if (!/^[a-z0-9][a-z0-9-]*$/.test(owner) || (urlRepository && urlRepository.split('/')[0] !== owner)) refuseTarget();
          urlRepository = normalizeRepo(segments.slice(0, 2).join('/')) || urlRepository || owner;
        }
        if (urlRepository) return urlRepository;
        const contextRepository = () => env.GH_REPO ? normalizeRepo(env.GH_REPO) || refuseTarget() : remoteRepository();
        // An owner the server can take as the hint; any other value chooses no account.
        const ownerName = value => /^[a-z0-9][a-z0-9-]*$/i.test(value) ? value.toLowerCase() : undefined;
        // gh search filters by owner (--owner, or org:, user: and repo: in the query), not by
        // repository. Each owner can be served by a different GitHub account, so the owner it
        // names is the target, before GH_REPO or the checkout. One search cannot use two accounts.
        if (args[0] === 'search') {
          // A flag's value (--label org:x is a label) is never read as the query; the switches are above.
          const owners = new Set(), repositories = new Set(), keywords = [];
          let ownerNamed = false;
          for (let index = 2, positional = false; index < args.length; index++) {
            const arg = args[index];
            if (positional || !arg.startsWith('-') || arg === '-') { keywords.push(arg); continue; }
            if (arg === '--') { positional = true; continue; }
            if (arg === '--owner' || arg.startsWith('--owner=')) {
              const value = arg === '--owner' ? args[++index] || '' : arg.slice(8);
              for (const owner of value.split(',').map(owner => ownerName(owner.trim())).filter(Boolean)) { owners.add(owner); ownerNamed = true; }
              continue;
            }
            if (!arg.includes('=') && !switches.includes(arg) && (arg.startsWith('--') || arg.length === 2)) index++;
          }
          // Read the query as gh builds it (after a keyword's first colon, text with a space or a quote
          // is quoted) and as GitHub reads it: a qualifier counts outside quotes, and not when negated.
          const quote = text => /[\s"]/.test(text) ? JSON.stringify(text) : text;
          const query = keywords.map(keyword => {
            const colon = keyword.indexOf(':');
            return colon < 0 ? quote(keyword) : keyword.slice(0, colon) + ':' + quote(keyword.slice(colon + 1));
          }).join(' ');
          const terms = [...query.matchAll(/(?:"(?:\\.|[^"\\])*"?|[^\s"])+/g)].map(match => match[0]);
          const addQualifier = (kind, text) => {
            let value = text;
            if (value.startsWith('"')) try { value = JSON.parse(value); } catch { return; }
            if (kind.toLowerCase() !== 'repo') {
              const owner = ownerName(value);
              if (owner) { owners.add(owner); ownerNamed = true; }
              return;
            }
            const repository = normalizeRepo(value);
            if (!repository) return;
            repositories.add(repository);
            owners.add(repository.split('/')[0]);
          };
          // Parentheses group terms; they are not part of a value. NOT before a term or a group, or a
          // '-' on a group, negates all of it at any depth, and a negated qualifier chooses no account.
          // A group left open runs to the end of the query, so nothing after an unclosed negated group
          // chooses the account; a ')' with no open group is ignored.
          const groups = [];
          let not = false;
          for (const term of terms) {
            let rest = term, closes = 0;
            for (;;) {
              if (rest.startsWith('-(')) { groups.push(true); rest = rest.slice(2); not = false; }
              else if (rest.startsWith('(')) { groups.push(not); rest = rest.slice(1); not = false; }
              else break;
            }
            while (rest.endsWith(')')) { rest = rest.slice(0, -1); closes++; }
            if (rest === 'NOT') not = true;
            else {
              const qualifier = !not && !groups.includes(true) && /^(org|user|repo):(.+)$/i.exec(rest);
              not = false;
              if (qualifier) addQualifier(qualifier[1], qualifier[2]);
            }
            for (; closes > 0 && groups.length; closes--) groups.pop();
          }
          if (owners.size > 1) {
            process.stderr.write('Paperclip: GitHub owner_target_ambiguous; this gh search names more than one owner (' + [...owners].sort().join(', ') +
              '), and each owner can need a different GitHub account. Run one search per owner.\n');
            process.exit(1);
          }
          if (owners.size === 1) return repositories.size === 1 && !ownerNamed ? [...repositories][0] : [...owners][0];
          const context = contextRepository();
          if (!context && !args.includes('--help') && !args.includes('-h')) process.stderr.write("Paperclip: this gh search names no owner or repository that can choose a GitHub account, so it runs on the default GitHub account and can miss another owner's private results. Name the owner with --owner or org:, or set GH_REPO, to choose.\n");
          return context;
        }
        // gh repo list <owner> lists that owner's repositories.
        if (args[0] === 'repo' && args[1] === 'list') {
          for (let index = 2; index < args.length; index++) {
            const arg = args[index];
            if (['-L', '--limit', '-l', '--language', '--topic', '--visibility', '--json', '-q', '--jq', '-t', '--template'].includes(arg)) { index++; continue; }
            if (arg.startsWith('-')) continue;
            if (ownerName(arg)) return ownerName(arg);
            break;
          }
        }
        if (args[0] === 'api') {
          const endpoints = args.slice(1).map(value => {
            try { return decodeURIComponent((/^[a-z][a-z0-9+.-]*:\/\//i.test(value) ? new URL(value).pathname : value.split(/[?#]/)[0])).replace(/\/+/g, '/'); }
            catch { return ''; }
          }).filter(endpoint => /^\/?(?:repos|orgs|users|graphql)(?:\/|$)/.test(endpoint));
          if (endpoints.length !== 1) return args.length === 2 && /^\/?user\/?$/.test(args[1]) ? undefined : refuseTarget();
          const endpoint = endpoints[0];
          // Templates deliberately use CLI context; literal owners never fall back.
          const context = /\{(?:owner|repo)\}/.test(endpoint) ? contextRepository()?.split('/') : [];
          const segments = endpoint.replace(/\{owner\}/g, context?.[0] || '').replace(/\{repo\}/g, context?.[1] || '').replace(/^\//, '').split('/');
          if (segments.some(segment => segment === '.' || segment === '..')) refuseTarget();
          if (segments[0] === 'repos') return normalizeRepo(segments.slice(1, 3).join('/')) || refuseTarget();
          if (['orgs', 'users'].includes(segments[0]) && /^[a-z0-9][a-z0-9-]*$/i.test(segments[1] || '')) return segments[1].toLowerCase();
          // GraphQL, aliases and unresolved endpoints cannot borrow origin's token.
          refuseTarget();
        }
        if (args[0] === 'repo') {
          const separator = args.indexOf('--'), target = separator < 0 ? args.slice(2).find(arg => normalizeRepo(arg)) : args[separator + 1];
          if (target) return normalizeRepo(target) || refuseTarget();
        }
        return contextRepository();
      }
      const remoteUrl = args.find(arg => /^(?:https?:\/\/|ssh:\/\/|git@)(?:git@)?(?:www\.)?github\.com[:/]/i.test(arg));
      if (remoteUrl) return normalizeRepo(remoteUrl) || refuseTarget();
      return remoteRepository();
    };
    const brokerAllowed = !anonymousLauncher && !brokerAnonymous;
    localOperation = !askpassPrompt && isLocalCommand(args);
    const askBroker = brokerAllowed && !localOperation;
    // A local command asks no broker. It can still need GitHub when it reads an
    // object that a partial clone did not download, so Git can ask the broker
    // through this launcher then. Git runs GIT_ASKPASS directly, without a shell.
    delete env.PAPERCLIP_GITHUB_ASKPASS_SOCKET;
    if (localOperation && program === 'git' && brokerAllowed && base && env.PAPERCLIP_GITHUB_BROKER_TOKEN) {
      const launcher = env.GIT_ASKPASS = fs.realpathSync(process.argv[1]);
      // The first password prompt runs this launcher once more to ask the broker.
      // Later prompts reuse that answer, which stays in this process's memory.
      // Without the socket, each prompt asks the broker itself.
      let password = null;
      const askBrokerOnce = () => password || (password = new Promise(resolve => {
        const request = spawn(launcher, ["Password for 'https://github.com': "], { env: { ...env,
          PAPERCLIP_GITHUB_OPERATION_ACTIVE: 'local', PAPERCLIP_GITHUB_ASKPASS_SOCKET: '' }, stdio: ['ignore', 'pipe', 'inherit'] });
        let output = '';
        request.stdout.setEncoding('utf8');
        request.stdout.on('data', chunk => { output += chunk; });
        request.once('error', () => resolve(''));
        request.once('close', code => resolve(code === 0 ? output.trim() : ''));
      }));
      const server = require('node:net').createServer({ allowHalfOpen: true }, socket => {
        let request = '';
        socket.setEncoding('utf8');
        socket.on('error', () => {});
        socket.on('data', chunk => { request += chunk; if (request.length > 64) socket.destroy(); });
        socket.on('end', () => {
          if (request !== 'password') { socket.end(); return; }
          askBrokerOnce().then(answer => socket.end(answer));
        });
      });
      // A socket path has a limit of about 100 bytes, and the launcher directory
      // can use most of that. So the socket gets its own private temporary directory.
      let socketPath = null;
      try {
        const socketDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'paperclip-askpass-'));
        process.once('exit', () => { try { fs.rmSync(socketDirectory, { recursive: true, force: true }); } catch {} });
        socketPath = path.join(socketDirectory, 'socket');
      } catch {}
      if (socketPath && await new Promise(resolve => {
        server.once('error', () => resolve(false));
        server.listen(socketPath, () => resolve(true));
      })) {
        server.unref();
        env.PAPERCLIP_GITHUB_ASKPASS_SOCKET = socketPath;
        closeAskpass = () => server.close();
      }
    }
    const repository = askBroker ? repositoryHint() : undefined;
    try {
    let response;
    if (askBroker && base && env.PAPERCLIP_GITHUB_BROKER_TOKEN) {
      // A slow or restarting control plane must not cost the operation its
      // managed identity, so a failed request is retried before giving up.
      // Busy (409) responses and transport failures keep separate budgets, and
      // the body is read inside the retry so a failed read is retried too.
      // Transport failures and 503 responses retry until the recovery deadline,
      // reading the broker location again so a replacement is used once published.
      // Authentication denials (401/403) still end the request at once.
      const recoveryDeadline = Date.now() + ${brokerRecoveryMs};
      let transportFailures = 0, conflicts = 0, result;
      for (;;) {
        try {
          const url = (env.PAPERCLIP_GITHUB_BROKER_URL || env.PAPERCLIP_API_URL).replace(/\/+$/, '').replace(/\/api$/, '') + '/runtime-tools/github/credentials';
          response = await fetch(url, {
            method: 'POST', redirect: 'error', signal: AbortSignal.timeout(10000),
            headers: { authorization: 'Bearer ' + (env.PAPERCLIP_GITHUB_BRIDGE_TOKEN || env.PAPERCLIP_API_KEY || env.PAPERCLIP_GITHUB_BROKER_TOKEN),
              'x-paperclip-github-capability': env.PAPERCLIP_GITHUB_BROKER_TOKEN, 'content-type': 'application/json',
              ...(repository ? { 'x-paperclip-github-repository': repository } : {}) },
            body: JSON.stringify(repository ? { repository } : {}),
          });
          // A sandbox gateway that outlived its controller answers 503 until
          // the replacement broker is published, so it waits like a refusal.
          if (response.status === 503 && Date.now() < recoveryDeadline) {
            await response.arrayBuffer().catch(() => {});
            throw new Error('broker unavailable');
          }
          if (response.status === 409 && conflicts < 29) {
            conflicts += 1;
            await response.arrayBuffer();
            await new Promise(resolve => setTimeout(resolve, 1000));
            continue;
          }
          result = response.ok ? await response.json() : null;
          break;
        } catch (error) {
          transportFailures += 1;
          if (transportFailures >= 3 && Date.now() >= recoveryDeadline) throw error;
          if (transportFailures === 3) {
            process.stderr.write('Paperclip: GitHub credential service is not reachable; waiting up to ' +
              Math.ceil((recoveryDeadline - Date.now()) / 1000) + ' seconds for it to return.\n');
          }
          await new Promise(resolve => setTimeout(resolve, Math.min(500 * transportFailures, 2000)));
          // A removed broker file means the task's access ended; nothing will return.
          if (readBroker() === 'absent') throw error;
        }
      }
      if (!response.ok) {
        diagnostic(response.status === 401 || response.status === 403 ? 'capability_rejected' : 'broker_response_unavailable');
      } else {
      if (result.status === 'unavailable') {
        const reason = typeof result.reason === 'string'
          ? result.reason.replace(/[\x00-\x1f\x7f]/g, ' ').slice(0, 500)
          : 'Check the GitHub connection in Paperclip';
        process.stderr.write('Paperclip: GitHub access unavailable: ' + reason + '. Continuing without GitHub credentials.\n');
      }
      connected = result.status === 'available';
      if (result.status === 'available' && configReady) {
        for (const [key, value] of Object.entries(result.env || {})) {
          if ((key === 'GIT_AUTHOR_DATE' || key === 'GIT_COMMITTER_DATE') && env[key] !== undefined) continue;
          if (/^(GH_TOKEN|GITHUB_TOKEN|PAPERCLIP_GIT_(TOKEN|REPOSITORY)|GIT_TERMINAL_PROMPT|GIT_AUTHOR_(NAME|EMAIL|DATE)|GIT_COMMITTER_(NAME|EMAIL|DATE)|GIT_CONFIG_COUNT|GIT_CONFIG_(KEY|VALUE)_\d+)$/.test(key) && typeof value === 'string') env[key] = value;
        }
      }
      }
    } else if (askBroker) { diagnostic('capability_missing'); }
    } catch { diagnostic('broker_transport_unavailable'); }
  }
  if (askpassPrompt) {
    // Without an answer, Git fails as it did before.
    const token = connected ? env.PAPERCLIP_GIT_TOKEN : '';
    if (token && !/[\r\n]/.test(token)) process.stdout.write(token + '\n');
    else process.exitCode = 1;
    return;
  }
  const connectorTool = connected ? connectorRepositoryTool(process.argv.slice(2)) : null;
  if (connectorTool) {
    process.stderr.write("Paperclip: use the GitHub connection's " + connectorTool + " tool instead of gh repo " + process.argv[3] +
      ", so the connection's access rules apply. " + (connectorTool === 'fork_repository'
        ? 'Then clone the fork or add it as a git remote.' : 'Then add the repository as a git remote and push.') + '\n');
    process.exitCode = 1;
    return;
  }
  // Only this invocation and its children inherit the captured credential.
  // A local operation holds none, so only its askpass prompts may run the launcher again.
  env.PAPERCLIP_GITHUB_OPERATION_ACTIVE = localOperation ? 'local' : '1';
  // Its Git children use the real binary, so steering cannot split a gh operation.
  env.PATH = originalPath.join(path.delimiter);
  // Nested shell aliases must not reload the parent launcher profile and
  // recapture a newer identity. All ordinary descendants stay in this operation.
  env.ZDOTDIR = configDirectory;
  env.BASH_ENV = '/dev/null';
  env.GIT_SSH_COMMAND = 'ssh -F /dev/null -o IdentityAgent=none -o IdentitiesOnly=yes -o IdentityFile=none -o BatchMode=yes';
  const child = spawn(executable, process.argv.slice(2), { env, stdio: credentialInput === undefined ? 'inherit' : ['pipe', 'inherit', 'inherit'] });
  if (credentialInput !== undefined) {
    child.stdin.on('error', () => {});
    child.stdin.end(credentialInput);
  }
  for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.on(signal, () => child.kill(signal));
  child.once('error', () => { process.stderr.write('Paperclip: GitHub command could not start.\n'); process.exitCode = 1; });
  child.once('exit', (code, signal) => { closeAskpass(); process.exitCode = code === null ? 128 : code; });
}
main().catch(() => { process.stderr.write('Paperclip: GitHub launcher_setup_failed.\n'); process.exitCode = 1; });
`;
}

/** Override inherited credentials even when adapters merge the host environment later. */
export function githubBrokerEnvironment(input: Record<string, unknown>, broker: { url: string; token: string }): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(input)) if (typeof value === "string") env[key] = value;
  for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "PAPERCLIP_GIT_TOKEN", "GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL", "GIT_CONFIG_COUNT", "PAPERCLIP_GITHUB_OPERATION_ACTIVE"]) env[key] = "";
  for (const key of Object.keys(env)) {
    if (/^GIT_CONFIG_(KEY|VALUE)_\d+$/.test(key)) env[key] = "";
  }
  env.GIT_CONFIG_GLOBAL = "/dev/null";
  env.GIT_CONFIG_SYSTEM = "/dev/null";
  env.GIT_CONFIG_NOSYSTEM = "1";
  env.GIT_TERMINAL_PROMPT = "0";
  env.GIT_ASKPASS = "";
  env.SSH_ASKPASS = "";
  env.GIT_SSH_COMMAND = "ssh -F /dev/null -o IdentityAgent=none -o IdentitiesOnly=yes -o IdentityFile=none -o BatchMode=yes";
  env.SSH_AUTH_SOCK = "";
  env.PAPERCLIP_GITHUB_BROKER_URL = broker.url;
  env.PAPERCLIP_GITHUB_BROKER_TOKEN = broker.token;
  return env;
}
