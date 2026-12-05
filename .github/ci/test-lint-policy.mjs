// AST metadata only: keep the pinned rules and their diagnostics unchanged.
// Python applies the diff/value/catch policy to these source locations on both sides.
import fs from 'node:fs';
import path from 'node:path';
import {nodeTestAPI} from './test-lint-node.mjs';

function rootName(node) {
  while (node && ['MemberExpression', 'CallExpression', 'TaggedTemplateExpression'].includes(node.type)) {
    node = node.object ?? node.callee ?? node.tag;
  }
  return node?.type === 'Identifier' ? node.name : null;
}

function memberName(node) {
  return node?.type === 'MemberExpression'
    ? (node.computed ? node.property.value : node.property.name) : null;
}

function isCase(node, api) {
  if (node?.type !== 'CallExpression' || !node.arguments.some(arg =>
    ['ArrowFunctionExpression', 'FunctionExpression'].includes(arg.type))) return false;
  return api.kind(node) === 'test' || ['test', 'it'].includes(rootName(node.callee)) ||
    (rootName(node.callee) === 't' && memberName(node.callee) === 'test');
}

function enclosingCase(node, api) {
  for (let current = node; current; current = current.parent) {
    if (isCase(current, api)) return current;
  }
  return null;
}

function numeric(node, source, seen = new Set()) {
  if (!node || seen.has(node)) return null;
  seen.add(node);
  if (node.type === 'Literal') {
    if (typeof node.value === 'number') return Number.isFinite(node.value) ? node.value : null;
    if (typeof node.value === 'boolean') return Number(node.value);
  }
  if (['TSAsExpression', 'TSSatisfiesExpression', 'TSNonNullExpression'].includes(node.type)) {
    return numeric(node.expression, source, seen);
  }
  if (node.type === 'UnaryExpression' && ['+', '-'].includes(node.operator)) {
    const value = numeric(node.argument, source, seen);
    return value === null ? null : (node.operator === '-' ? -value : value);
  }
  if (node.type === 'Identifier') {
    for (let scope = source.getScope(node); scope; scope = scope.upper) {
      const variable = scope.set.get(node.name);
      if (!variable) continue;
      const definition = variable.defs[0];
      if (variable.defs.length === 1 && definition?.parent?.kind === 'const' &&
          variable.references.every(reference => !reference.isWrite() || reference.init)) {
        return numeric(definition.node.init, source, seen);
      }
      break;
    }
  }
  return null;
}

function valueNode(node, rule) {
  if (rule === 'no-flake-masking') return node.type === 'Property' ? node.value : node;
  if (rule !== 'no-fixed-sleep') return null;
  const argument = node.argument;
  if (argument?.type === 'CallExpression') return argument.arguments[0];
  // Upstream has already established that this Promise is a setTimeout sleep.
  const executor = argument?.arguments?.[0];
  let body = executor?.body;
  if (body?.type === 'BlockStatement') body = body.body[0]?.expression;
  return body?.arguments?.[1];
}

export function withMetadata(plugin, rule, directory) {
  const original = plugin.rules[rule];
  return {
    ...plugin,
    rules: {
      [rule]: {
        ...original,
        create(context) {
          const source = context.sourceCode;
          const api = nodeTestAPI(source);
          const reports = [];
          const cases = [];
          const triggers = [];
          const proxy = Object.create(context);
          Object.defineProperty(proxy, 'report', {value: report => {
            reports.push(report);
            context.report(report);
          }});
          const visitors = original.create(proxy);
          const tokens = node => source.getTokens(node).map(token => token.value).join(' ');
          // AST identity ignores whitespace, comments and literal spelling/quote changes.
          const identity = node => JSON.stringify(node, (key, value) => {
            if (['parent', 'range', 'loc', 'start', 'end', 'raw', 'comments', 'tokens'].includes(key)) return undefined;
            return typeof value === 'bigint' ? String(value) : value;
          });
          const comments = source.getAllComments();
          function caseName(node) {
            const names = [];
            for (let current = node; current; current = current.parent) {
              if (current.type === 'CallExpression' &&
                  (['test', 'it', 'describe', 'suite'].includes(rootName(current.callee)) ||
                    ['test', 'suite'].includes(api.kind(current)))) {
                const title = api.title(current);
                if (title) names.unshift(identity(title));
              }
            }
            return names.join(' / ');
          }
          function aboveCase(comment, owner) {
            if (comment.type !== 'Line' || comment.loc.end.line !== owner.loc.start.line - 1) return false;
            // Require a standalone comment on the physically adjacent line: no blank
            // line, intervening statement, or trailing comment on another call.
            const lineStart = source.text.lastIndexOf('\n', comment.range[0] - 1) + 1;
            return /^[ \t]*$/.test(source.text.slice(lineStart, comment.range[0])) &&
              /^\r?\n[ \t]*$/.test(source.text.slice(comment.range[1], owner.range[0]));
          }
          function belongsToCase(comment, owner) {
            return (comment.range[0] >= owner.range[0] && comment.range[1] <= owner.range[1]) ||
              aboveCase(comment, owner);
          }
          function details(node) {
            const owner = enclosingCase(node, api);
            const ordinal = owner ? cases.filter(other =>
              other.range[0] < owner.range[0] && caseName(other) === caseName(owner)).length : 0;
            const ownedComments = comments.filter(comment => {
              if (!owner || !belongsToCase(comment, owner)) return false;
              // A child's catch (inside or above it) does not protect its parent or sibling.
              return !cases.some(child => child !== owner && child.range[0] > owner.range[0] &&
                child.range[1] < owner.range[1] && belongsToCase(comment, child));
            });
            const catches = ownedComments.flatMap(comment => [...comment.value.matchAll(
              /^\s*(?:\*\s*)?(?:#\s*)?catch:\s*(https?:\/\/[^\s<>]+)/gm)].map(match => match[1]));
            return {line: node.loc.start.line, end: node.loc.end.line,
              case: owner ? `${caseName(owner)} #${ordinal}` : null,
              protected: catches.length > 0, catches};
          }
          return {
            ...visitors,
            CallExpression(node) {
              if (isCase(node, api)) cases.push(node);
              if (rule === 'no-test-doubles') {
                const name = memberName(node.callee) ??
                  (node.callee.type === 'Identifier' ? node.callee.name : null);
                const hook = ['before', 'after', 'beforeEach', 'afterEach', 'beforeAll', 'afterAll'].includes(name);
                const framework = ['vi', 'jest', 'sinon', 'mock', 't', 'sandbox'].includes(rootName(node.callee));
                const clock = /(?:clock|fake.?timers|mock\s*\.\s*timers)/i.test(tokens(node.callee));
                const trigger = ['spyOn', 'spy', 'stub', 'useFakeTimers', 'useFakeTime', 'setSystemTime'].includes(name) ||
                  (framework && ['method', 'getter', 'setter', 'fn', 'mock', 'mockImplementation',
                    'mockImplementationOnce', 'mockReturnValue', 'mockResolvedValue',
                    'advanceTimersByTime', 'advanceTimersToNextTimer', 'runAllTimers'].includes(name)) ||
                  (clock && ['install', 'enable', 'tick', 'setTime', 'reset'].includes(name));
                const nodeMock = api.mockPath(node.callee);
                const nodeTrigger = nodeMock?.[0] === 'mock' &&
                  ['module', 'method', 'getter', 'setter', 'property', 'fn', 'enable', 'tick', 'runAll', 'setTime', 'reset'].includes(nodeMock.at(-1));
                const nodeHook = api.kind(node) === 'hook';
                if (hook || trigger || nodeHook || nodeTrigger) {
                  triggers.push({node, key: hook || nodeHook ? identity(node.callee) : identity(node)});
                }
              }
              visitors.CallExpression?.(node);
            },
            'Program:exit'(program) {
              visitors['Program:exit']?.(program);
              if (rule === 'no-test-doubles') {
                // Also retain upstream-recognized replacements (assignments, aliased calls,
                // fake globals), not only the explicit spy/clock/hook calls above.
                for (const {node} of reports) {
                  if (!triggers.some(trigger => trigger.node === node)) {
                    triggers.push({node, key: identity(node)});
                  }
                }
              }
              const metadata = reports.map(report => {
                const node = report.node;
                const value = valueNode(node, rule);
                let key = node.type;
                if (node.type === 'Property') key += ':' + tokens(node.key);
                else if (rule === 'no-fixed-sleep') {
                  key += ':' + tokens(node).replace(/\b\d[\d_]*(?:\.\d+)?\b/g, '<number>');
                }
                return {...details(node), column: node.loc.start.column + 1, key,
                  value: numeric(value, source), expression: value ? tokens(value) : null};
              });
              fs.mkdirSync(directory, {recursive: true});
              fs.writeFileSync(path.join(directory, encodeURIComponent(context.filename) + '.json'),
                JSON.stringify({filename: context.filename, reports: metadata,
                  triggers: triggers.map(({node, key}) => ({...details(node), key}))}));
            },
          };
        },
      },
    },
  };
}
