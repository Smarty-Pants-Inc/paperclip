// node:test spellings of the pinned rules, plus the local focused-test rule.
// Keep real AST nodes/locations so diff, numeric and catch policy stay unchanged.
const functions = new Set(['ArrowFunctionExpression', 'FunctionExpression', 'FunctionDeclaration']);
const cases = new Set(['test', 'it']);
const hooks = new Set(['before', 'after', 'beforeEach', 'afterEach']);

function key(node) {
  if (!node) return null;
  return node.type === 'Identifier' ? node.name : node.type === 'Literal' ? String(node.value) : null;
}

function member(node) {
  return node?.type === 'MemberExpression' && (!node.computed || node.property.type === 'Literal')
    ? key(node.property) : null;
}

function binding(pattern, name) {
  if (pattern?.type === 'Identifier') return pattern.name === name ? [] : null;
  if (pattern?.type !== 'ObjectPattern') return null;
  for (const property of pattern.properties) {
    if (property.type !== 'Property' || (property.computed && property.key.type !== 'Literal')) continue;
    const rest = binding(property.value, name);
    if (rest) return [key(property.key), ...rest];
  }
  return null;
}

// Lexical resolution: imports, CommonJS require, immutable aliases/destructuring,
// and the first parameter of a node:test test/hook callback. Never names alone.
export function nodeTestAPI(source) {
  function variable(node) {
    for (let scope = source.getScope(node); scope; scope = scope.upper) {
      if (scope.set.has(node.name)) return scope.set.get(node.name);
    }
    return null;
  }
  function resolve(node, seen = new Set()) {
    if (!node || seen.has(node)) return null;
    seen = new Set(seen).add(node);
    if (['ChainExpression', 'TSAsExpression', 'TSSatisfiesExpression', 'TSNonNullExpression'].includes(node.type)) {
      return resolve(node.expression, seen);
    }
    if (node.type === 'MemberExpression') {
      const base = resolve(node.object, seen);
      const name = member(node);
      return base && name !== null ? [...base, name] : null;
    }
    if (node.type === 'CallExpression' && node.callee.type === 'Identifier' &&
        node.callee.name === 'require' && !variable(node.callee)?.defs.length &&
        node.arguments.length === 1 && node.arguments[0].type === 'Literal') {
      return [String(node.arguments[0].value)];
    }
    if (node.type !== 'Identifier') return null;
    const value = variable(node);
    if (!value?.defs.length) {
      return ['setTimeout', 'Promise', 'globalThis', 'global', 'window', 'undefined'].includes(node.name)
        ? ['global', node.name] : null;
    }
    if (value.defs.length !== 1 || value.references.some(ref => ref.isWrite() && !ref.init)) return null;
    const definition = value.defs[0];
    const declaration = definition.node;
    if (definition.parent?.type === 'ImportDeclaration') {
      const module = String(definition.parent.source.value);
      if (declaration.type === 'ImportNamespaceSpecifier') return [module];
      if (declaration.type === 'ImportDefaultSpecifier') return [module, ...(module === 'node:test' ? ['test'] : [])];
      if (declaration.type === 'ImportSpecifier') return [module, key(declaration.imported)];
    }
    if (declaration.type === 'VariableDeclarator') {
      const suffix = binding(declaration.id, node.name);
      const base = resolve(declaration.init, seen);
      return base && suffix ? [...base, ...suffix] : null;
    }
    if (definition.type === 'Parameter') {
      let fn = declaration;
      while (fn && !functions.has(fn.type)) fn = fn.parent;
      const suffix = binding(fn?.params[0], node.name);
      const call = fn?.parent;
      if (suffix && call?.type === 'CallExpression' && bodyCall(call, seen)) {
        return ['node:test', 'context', ...suffix];
      }
    }
    return null;
  }
  function path(node, seen) {
    const names = resolve(node, seen);
    if (names?.[0] !== 'node:test') return null;
    // require('node:test') is both callable and a namespace; ESM's default is test.
    if (names[1] === 'test' && names.length > 2 &&
        ['mock', 'test', 'it', 'describe', 'suite', ...hooks].includes(names[2])) names.splice(1, 1);
    return names.slice(1);
  }
  function kind(call, seen) {
    const names = path(call.callee, seen);
    if (!names) return null;
    if (!names.length) return 'test';
    if (names[0] === 'context') return names[1] === 'test' ? 'test' : hooks.has(names[1]) ? 'hook' : null;
    if (cases.has(names[0])) return 'test';
    if (hooks.has(names[0])) return 'hook';
    if (['describe', 'suite'].includes(names[0])) return 'suite';
    return null;
  }
  function bodyCall(call, seen) {
    return ['test', 'hook'].includes(kind(call, seen));
  }
  function inBody(node) {
    let fn = node.parent;
    while (fn && !functions.has(fn.type)) fn = fn.parent;
    return fn?.parent?.type === 'CallExpression' && bodyCall(fn.parent);
  }
  function mockPath(node) {
    const names = path(node);
    return names?.[0] === 'context' && names[1] === 'mock' ? names.slice(1) : names;
  }
  function undefinedValue(node) {
    return !node || resolve(node)?.join('.') === 'global.undefined';
  }
  function optionsObject(node, seen = new Set()) {
    if (!node || seen.has(node)) return false;
    if (node.type === 'ObjectExpression') return true;
    if (['TSAsExpression', 'TSSatisfiesExpression', 'TSNonNullExpression'].includes(node.type)) {
      return optionsObject(node.expression, new Set(seen).add(node));
    }
    if (node.type !== 'Identifier') return false;
    const value = variable(node);
    if (value?.defs.length !== 1 || value.references.some(ref => ref.isWrite() && !ref.init)) return false;
    const declaration = value.defs[0].node;
    return declaration.type === 'VariableDeclarator' && declaration.id.type === 'Identifier' &&
      optionsObject(declaration.init, new Set(seen).add(node));
  }
  function title(call) {
    const first = call.arguments[0];
    // Node's name is optional. Options/callbacks are not case identity: their
    // timeout/body edits must still compare to the same unnamed baseline case.
    return kind(call) && (first?.type === 'ObjectExpression' || functions.has(first?.type)) ? null : first;
  }
  function timer(node) {
    const names = resolve(node);
    if (!names) return null;
    if (['node:timers/promises', 'timers/promises'].includes(names[0])) {
      return names.slice(1).join('.') === 'setTimeout' || names.slice(1).join('.') === 'scheduler.wait'
        ? 'promise' : null;
    }
    return (['node:timers', 'timers'].includes(names[0]) && names[1] === 'setTimeout') ||
      (names[0] === 'global' && ['setTimeout', 'globalThis.setTimeout', 'global.setTimeout', 'window.setTimeout']
        .includes(names.slice(1).join('.'))) ? 'callback' : null;
  }
  function sleep(node) {
    if (node.type === 'CallExpression') return timer(node.callee) === 'promise';
    if (node.type !== 'NewExpression' || resolve(node.callee)?.join('.') !== 'global.Promise') return false;
    const fn = node.arguments[0];
    if (!functions.has(fn?.type) || fn.params[0]?.type !== 'Identifier') return false;
    let call = fn.body;
    if (call.type === 'BlockStatement') {
      if (call.body.length !== 1 || call.body[0].type !== 'ExpressionStatement') return false;
      call = call.body[0].expression;
    }
    if (call.type !== 'CallExpression' || timer(call.callee) !== 'callback') return false;
    let handler = call.arguments[0];
    if (handler?.type === 'ArrowFunctionExpression' && handler.body.type === 'CallExpression') handler = handler.body.callee;
    return handler?.type === 'Identifier' && variable(handler) === variable(fn.params[0]);
  }
  return {path, kind, inBody, mockPath, undefinedValue, optionsObject, title, sleep};
}

// Separate from numeric/catch policy: neither a catch comment nor a ruling link
// can excuse focus. Report the actual .only token (or options property), so an
// unchanged focus elsewhere in a changed file remains outside added-line scope.
export default {
  rules: {
    'no-focused-tests': {
      meta: {
        type: 'problem', schema: [],
        messages: {focus: 'focused test (.only / only: true) can switch off other tests; remove it before committing'},
      },
      create(context) {
        const api = nodeTestAPI(context.sourceCode);
        const testKind = node => ['test', 'suite'].includes(api.kind({callee: node})) ||
          api.path(node)?.[0] === 'only'; // callable require('node:test').only
        function namedTest(node) {
          while (node && ['MemberExpression', 'CallExpression', 'TaggedTemplateExpression',
            'ChainExpression', 'TSAsExpression', 'TSNonNullExpression', 'TSSatisfiesExpression'].includes(node.type)) {
            if (node.type === 'MemberExpression' &&
                !['only', 'each', 'concurrent', 'sequential', 'skip', 'todo', 'skipIf', 'runIf', 'fails', 'extend']
                  .includes(member(node))) return false;
            node = node.object ?? node.callee ?? node.tag ?? node.expression;
          }
          return node?.type === 'Identifier' && ['test', 'it', 'describe', 'suite'].includes(node.name);
        }
        const report = node => context.report({node, messageId: 'focus'});
        return {
          MemberExpression(node) {
            if (member(node) === 'only' && (testKind(node) || namedTest(node))) report(node.property);
          },
          CallExpression(node) {
            // A statically aliased node:test focused function has no member at
            // its call site. Resolve it just like the existing node:test APIs.
            const names = api.path(node.callee);
            if (node.callee.type === 'Identifier' && testKind(node.callee) && names?.includes('only')) {
              report(node.callee);
            }
            if (!['test', 'suite'].includes(api.kind(node)) && !namedTest(node.callee)) return;
            for (const argument of node.arguments.slice(0, 3)) {
              if (argument.type !== 'ObjectExpression') continue;
              for (const property of argument.properties) {
                if (property.type === 'Property' && (!property.computed || property.key.type === 'Literal') &&
                    key(property.key) === 'only' && property.value.type === 'Literal' && property.value.value === true) {
                  report(property);
                }
              }
            }
          },
        };
      },
    },
  },
};

export function withNodeTest(plugin, rule) {
  const original = plugin.rules[rule];
  if (!['no-test-doubles', 'no-module-mocking', 'no-fixed-sleep', 'no-flake-masking'].includes(rule)) return plugin;
  const {createOnce, ...definition} = original;
  return {...plugin, rules: {...plugin.rules, [rule]: {...definition,
    create(context) {
      const api = nodeTestAPI(context.sourceCode);
      const reported = new Set();
      const pending = [];
      let fakeTimers = false;
      const reportKey = report => `${report.node.range.join(':')}:${report.messageId}`;
      const proxy = Object.create(context);
      Object.defineProperty(proxy, 'report', {value: report => {
        if (rule === 'no-fixed-sleep' && fakeTimers && report.messageId === 'sleep') return;
        reported.add(reportKey(report));
        context.report(report);
      }});
      const visitors = (original.create ?? createOnce)(proxy);
      return {...visitors,
        CallExpression(node) {
          visitors.CallExpression?.(node);
          const names = api.mockPath(node.callee);
          const method = names?.length === 2 && names[0] === 'mock' ? names[1] : null;
          if (names?.join('.') === 'mock.timers.enable' ||
              (node.callee.type === 'MemberExpression' && member(node.callee) === 'useFakeTimers' &&
                node.callee.object.type === 'Identifier' && node.callee.object.name === 'vi')) fakeTimers = true;
          if (rule === 'no-module-mocking' && method === 'module') pending.push({node, messageId: 'moduleMock'});
          if (rule === 'no-test-doubles' && (method === 'module' ||
              (method === 'fn' && !(node.arguments.length === 1 && api.optionsObject(node.arguments[0])) &&
                node.arguments.some(arg => !api.undefinedValue(arg))) ||
              (method === 'property' && node.arguments.length > 2) ||
              (['method', 'getter', 'setter'].includes(method) && !api.undefinedValue(node.arguments[2]) &&
                !api.optionsObject(node.arguments[2])) ||
              (names?.[0] === 'mock' && ['mockImplementation', 'mockImplementationOnce'].includes(names.at(-1))))) {
            pending.push({node, messageId: 'replacement'});
          }
          if (rule === 'no-flake-masking' && ['test', 'suite'].includes(api.kind(node))) {
            for (const argument of node.arguments.slice(0, 3)) {
              if (argument.type !== 'ObjectExpression') continue;
              for (const property of argument.properties) {
                if (property.type !== 'Property' || property.computed) continue;
                const name = key(property.key);
                if (['retry', 'timeout'].includes(name)) pending.push({node: property, messageId: name});
              }
            }
          }
        },
        AwaitExpression(node) {
          visitors.AwaitExpression?.(node);
          if (rule === 'no-fixed-sleep' && api.inBody(node) && api.sleep(node.argument)) {
            pending.push({node, messageId: 'sleep'});
          }
        },
        'Program:exit'(program) {
          visitors['Program:exit']?.(program);
          for (const report of pending) {
            if (rule === 'no-fixed-sleep' && fakeTimers) continue;
            if (!reported.has(reportKey(report))) {
              reported.add(reportKey(report));
              context.report(report);
            }
          }
        },
      };
    },
  }}};
}
