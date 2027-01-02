/**
 * Fork: the part of the managed GitHub launcher that reads which repository or owner a
 * git or gh command names, so that the broker can answer with the right account.
 * This is launcher source text, not code of this module. github-launcher.ts puts it,
 * unchanged, between "base" and "brokerAllowed".
 * It reads fs, path, spawnSync, program, executable, originalPath, gitValueOptions,
 * gitFlagOptions and env. It sets gitCommand, gitOperationMode and credentialInput.
 * The launcher uses its args and repositoryHint afterwards.
 */
export const repositorySelectionSource = String.raw`    const args = process.argv.slice(2);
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
    if (program === 'git') gitCommand = args[commandIndex];
    // Only the mode itself, as the command's sole argument, ends or shows an operation
    // in progress; the same text as a message, a path or an option's value does not.
    const modeArgs = program === 'git' ? args.slice(commandIndex + 1) : [];
    gitOperationMode = modeArgs.length === 1 && (['--abort', '--quit', '--show-current-patch'].includes(modeArgs[0]) || modeArgs[0].startsWith('--show-current-patch='));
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
        // Marked like the command's own child, so a PATH shim that calls this launcher back is refused at once.
        const result = spawnSync(git, [...prefix, 'remote', 'get-url', ...(command === 'push' ? ['--push'] : []), remote],
          { env: { ...env, PAPERCLIP_GITHUB_OPERATION_ACTIVE: '1' }, encoding: 'utf8', timeout: 2000, maxBuffer: 65536 });
        return result.status === 0 ? normalizeRepo(result.stdout.trim()) : undefined;
      };
      if (program === 'gh') {
        // An owner the server can take as the hint; any other value chooses no account.
        const ownerName = value => /^[a-z0-9][a-z0-9-]*$/i.test(value) ? value.toLowerCase() : undefined;
        const contextRepository = () => env.GH_REPO ? normalizeRepo(env.GH_REPO) || refuseTarget() : remoteRepository();
        // gh search and gh repo list are read once, the way gh (cobra and pflag) reads them. The tables hold
        // every flag of gh 2.97.0 and of gh 2.107.0, the version the Dockerfiles install; 2.107.0 adds only
        // --search-type to gh search issues. Read them again from --help when the gh version changes. Each
        // command's flags: 'R/repo' has the letter R and the name repo; the first list takes a value.
        const searchFlags = ['L/limit q/jq t/template json owner', 'w/web help'];
        const ghFlags = {
          'search code': ['R/repo extension filename language match size', ''],
          'search commits': ['R/repo order sort author author-date author-email author-name committer committer-date committer-email committer-name hash parent tree visibility', 'merge'],
          'search issues': ['R/repo order sort app assignee author closed commenter comments created interactions involves label language match mentions milestone project reactions search-type state team-mentions updated visibility',
            'archived include-prs locked no-assignee no-label no-milestone no-project'],
          'search prs': ['R/repo order sort app assignee author closed commenter comments created interactions involves label language match mentions milestone project reactions state team-mentions updated visibility B/base H/head merged-at review review-requested reviewed-by checks',
            'archived locked no-assignee no-label no-milestone no-project draft merged'],
          'search repos': ['order sort created followers include-forks forks good-first-issues help-wanted-issues language license match number-topics size stars topic updated visibility', 'archived'],
          'repo list': ['L/limit l/language q/jq t/template json topic visibility', 'archived fork help no-archived private public source'],
        };
        // cobra finds a subcommand as the first word that is not a flag or a flag's value: a flag the
        // command does not know as a switch (gh, search and repo know --help, gh also --version) is taken
        // to have the next argument as its value, unless it has '='; '--' ends the search, and so does a
        // flag whose value would be the last argument. The subcommand's own flags read what is left.
        const subcommandAt = (words, switches) => {
          for (let index = 0; index < words.length; index++) {
            const arg = words[index];
            if (arg === '--') return -1;
            if (arg.startsWith('-') && !arg.includes('=') && (arg.startsWith('--') ? !switches.includes(arg.slice(2)) : arg.length === 2)) {
              if (index + 2 >= words.length) return -1;
              index++;
            } else if (arg !== '' && !arg.startsWith('-')) return index;
          }
          return -1;
        };
        const without = (words, at) => words.filter((_, index) => index !== at);
        const topAt = subcommandAt(args, ['help', 'version']), top = args[topAt], afterTop = without(args, topAt);
        const subAt = ['search', 'repo'].includes(top) ? subcommandAt(afterTop, ['help']) : -1, sub = afterTop[subAt];
        const ghCommand = top === 'search' ? (ghFlags['search ' + sub] ? 'search ' + sub : 'search') : top === 'repo' && ['list', 'ls'].includes(sub) ? 'repo list' : '';
        const words = ghCommand === 'search' ? afterTop : without(afterTop, subAt);
        // What the tables do not know (a flag they do not hold, a flag that takes a value but has none, a gh
        // search subcommand they do not hold) leaves this reading for the whole command: the command then
        // chooses its account as every other gh command does below, as before this reading existed, with a
        // note that names no argument.
        let unread = false;
        known: if (ghCommand) {
          const spec = ghFlags[ghCommand];
          // gh search with no subcommand, or only asking for help, shows help; another word there is not read.
          if (!spec && words.some(arg => arg !== '--help' && arg !== '-h')) unread = true;
          const long = new Map(), short = new Map();
          if (spec) [[spec[0] + (top === 'search' ? ' ' + searchFlags[0] : ''), true], [spec[1] + (top === 'search' ? ' ' + searchFlags[1] : ''), false]]
            .forEach(([list, takesValue]) => list.split(' ').filter(Boolean).forEach(flag => {
              const [letter, name] = flag.includes('/') ? flag.split('/') : ['', flag];
              long.set(name, { name, takesValue });
              if (letter) short.set(letter, { name, takesValue });
            }));
          // pflag's rules. A flag that takes a value takes '=value', the rest of its short group, or else the
          // next argument, whatever it is ('--' too). '--' ends the flags only where no flag takes it. Short
          // flags join: the first letter that takes a value takes the rest of the group ('-wRx/y', '-R=x/y').
          // An unknown -h asks for help: gh reads no further, so nothing after it is used, but the rest is
          // still looked through for what the tables do not know, the rest of its own short group too ('-hY',
          // '-whY'); '=' after it starts its value. Another unknown flag, or a flag left without its value,
          // ends the reading (see unread above).
          const values = new Map(), keywords = [];
          let help = !spec, afterHelp = false;
          const set = (flag, value) => { if (!afterHelp) values.set(flag.name, [...(values.get(flag.name) || []), value]); };
          reading: for (let index = 0; spec && !unread && index < words.length; index++) {
            const arg = words[index];
            if (arg.length < 2 || arg[0] !== '-') { if (!afterHelp) keywords.push(arg); continue; }
            if (arg === '--') { if (!afterHelp) keywords.push(...words.slice(index + 1)); break; }
            if (arg[1] === '-') {
              const equal = arg.indexOf('='), flag = long.get(arg.slice(2, equal < 0 ? undefined : equal));
              if (!flag || arg[2] === '-') { unread = true; break; }
              if (equal >= 0) set(flag, arg.slice(equal + 1));
              else if (!flag.takesValue) set(flag, 'true');
              else if (index + 1 < words.length) set(flag, words[++index]);
              else unread = true;
              continue;
            }
            if (arg.startsWith('-test.')) continue;
            for (let at = 1; at < arg.length; at++) {
              const flag = short.get(arg[at]);
              if (!flag && arg[at] === 'h') { help = afterHelp = true; if (arg[at + 1] === '=') break; continue; }
              if (!flag) { unread = true; break reading; }
              if (arg[at + 1] === '=' && at + 2 < arg.length) { set(flag, arg.slice(at + 2)); break; }
              if (!flag.takesValue) { set(flag, 'true'); continue; }
              if (at + 1 < arg.length) set(flag, arg.slice(at + 1));
              else if (index + 1 < words.length) set(flag, words[++index]);
              else unread = true;
              break;
            }
          }
          if (unread) {
            process.stderr.write('Paperclip: this gh command has an argument that the launcher does not know, so its arguments were not read the way gh reads them to choose the GitHub account. To choose the account, set GH_REPO to a repository of the owner.\n');
            break known;
          }
          // --help is a switch whose last value counts, read as Go's strconv.ParseBool reads it (--help=false
          // is a real search); another value is gh's error. An unknown -h, above, always asks for help.
          if (!help) for (const value of values.get('help') || []) {
            if (/^(?:1|t|T|TRUE|true|True)$/.test(value)) help = true;
            else if (/^(?:0|f|F|FALSE|false|False)$/.test(value)) help = false;
            else refuseTarget();
          }
          // pflag reads each value of a list flag (-R, --owner) as the first record of Go's encoding/csv. It
          // drops one carriage return at the end of the value, reads CR LF as LF, skips empty lines before the
          // record, and ends the record at a line break outside quotes. Fields split at ','; a quoted field may
          // hold ',', '""' and line breaks. A stray quote, an unclosed quote or no record at all is gh's error,
          // so it is refused here. An empty value is an empty list, and gh drops empty fields.
          const listValues = name => (values.get(name) || []).flatMap(value => {
            if (value === '') return [];
            const lines = value.split(/(?<=\n)/).filter(Boolean).map((line, index, all) => {
              if (index === all.length - 1 && line.endsWith('\r')) line = line.slice(0, -1);
              return line.endsWith('\r\n') ? line.slice(0, -2) + '\n' : line;
            });
            let next = 0;
            while (next < lines.length && (lines[next] === '' || lines[next] === '\n')) next++;
            if (next >= lines.length) refuseTarget();
            const fields = [];
            for (let line = lines[next++]; line !== null;) {
              if (line[0] !== '"') {
                const comma = line.indexOf(','), field = comma < 0 ? line.replace(/\n$/, '') : line.slice(0, comma);
                if (field.includes('"')) refuseTarget();
                fields.push(field);
                line = comma < 0 ? null : line.slice(comma + 1);
                continue;
              }
              let field = '';
              for (line = line.slice(1); ;) {
                const quote = line.indexOf('"');
                if (quote < 0) {
                  if (!line || next >= lines.length) refuseTarget();
                  field += line; line = lines[next++];
                  continue;
                }
                field += line.slice(0, quote); line = line.slice(quote + 1);
                if (line[0] === '"') { field += '"'; line = line.slice(1); continue; }
                if (line[0] === ',') { line = line.slice(1); break; }
                if (line !== '' && line !== '\n') refuseTarget();
                line = null;
                break;
              }
              fields.push(field);
            }
            return fields.filter(Boolean);
          });
          const ambiguous = names => {
            process.stderr.write('Paperclip: GitHub owner_target_ambiguous; this gh search names more than one owner (' + names.sort().join(', ') +
              '), and each owner can need a different GitHub account. Run one search per owner.\n');
            process.exit(1);
          };
          const explicit = new Set(listValues('repo').map(value => normalizeRepo(value) || refuseTarget()));
          // gh repo list <owner> lists that owner's repositories.
          if (ghCommand === 'repo list') return ownerName(keywords[0] || '') || contextRepository();
          // gh search filters by owner (--owner, or org:, user: and repo: in the query), not by
          // repository. Each owner can be served by a different GitHub account, so the owner it
          // names is the target, before GH_REPO or the checkout. One search cannot use two accounts.
          // A GitHub URL in the search words is text to search for, not a target.
          const owners = new Set(), repositories = new Set();
          let ownerNamed = false;
          for (const owner of listValues('owner').map(ownerName).filter(Boolean)) { owners.add(owner); ownerNamed = true; }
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
          // A repository that -R or --repo names is the target, before every owner that --owner, org: or user:
          // names. gh adds -R's repositories to the repo: qualifiers of the query, so the search covers all of
          // them: repositories of one owner are served by that owner's account, and repositories of two owners
          // cannot share one.
          if (explicit.size) {
            const all = new Set([...explicit, ...repositories]), allOwners = new Set([...all].map(repository => repository.split('/')[0]));
            if (allOwners.size > 1) ambiguous([...allOwners]);
            return all.size === 1 ? [...all][0] : [...allOwners][0];
          }
          if (owners.size > 1) ambiguous([...owners]);
          if (owners.size === 1) return repositories.size === 1 && !ownerNamed ? [...repositories][0] : [...owners][0];
          const context = contextRepository();
          if (!context && !help) process.stderr.write("Paperclip: this gh search names no owner or repository that can choose a GitHub account, so it runs on the default GitHub account and can miss another owner's private results. Name the owner with --owner or org:, or set GH_REPO, to choose.\n");
          return context;
        }
        let explicitRepository, urlRepository;
        for (let index = 0; index < args.length && args[index] !== '--'; index++) {
          const arg = args[index];
          if (arg === '-R' || arg === '--repo' || arg.startsWith('--repo=') || /^-R./.test(arg)) {
            const value = arg === '-R' || arg === '--repo' ? args[++index] : arg.slice(arg.startsWith('--') ? 7 : 2);
            explicitRepository = normalizeRepo(value) || refuseTarget();
          }
        }
        if (explicitRepository) return explicitRepository;
        // URLs are targets regardless of command-specific option arity.
        for (const value of args) if (/^https?:\/\/(?:www\.)?github\.com(?::\d+)?(?:\/|$)/i.test(value)) {
          let url;
          try { url = new URL(value); } catch { refuseTarget(); }
          const segments = url.pathname.split('/').slice(1), owner = segments[0].toLowerCase();
          if (!/^[a-z0-9][a-z0-9-]*$/.test(owner) || (urlRepository && urlRepository.split('/')[0] !== owner)) refuseTarget();
          urlRepository = normalizeRepo(segments.slice(0, 2).join('/')) || urlRepository || owner;
        }
        if (urlRepository) return urlRepository;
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
    };`;
