// One import edge only. This deliberately is not pnpm verify's transitive graph.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { parseSync } from "oxc-parser";
import { repositoryFileInputs } from "./repository-file-inputs.mjs";

export const unitTestPath = file => /\.(?:test|spec|node-test|integration)\.[cm]?[jt]sx?$/.test(file);
const extensions = [".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs"];

export function directTestIndex({ root = process.cwd(), tracked, changed = [] } = {}) {
  tracked ??= execFileSync("git", ["ls-files", "-z"], { cwd: root, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 }).split("\0").filter(Boolean);
  // Include deleted paths as resolution candidates. Their direct importers
  // still need to run even though the source has left this checkout.
  const files = new Set([...tracked, ...changed]);
  const packages = new Map();
  for (const file of tracked.filter(file => file.endsWith("/package.json") || file === "package.json")) {
    const pkg = JSON.parse(readFileSync(path.join(root, file), "utf8"));
    if (pkg.name) packages.set(pkg.name, { directory: path.posix.dirname(file), ...pkg });
  }
  const resolveFile = candidate => {
    candidate = path.posix.normalize(candidate);
    // TS's NodeNext .js spelling refers to its .ts source. Build exports refer
    // to the corresponding source, not a traversal through a barrel's exports.
    const source = candidate.replace(/(^|\/)dist\//, "$1src/");
    for (const base of [...new Set([source, candidate])]) {
      const stem = base.replace(/\.[cm]?[jt]sx?$/, "");
      const emitted = { ".js": [".ts", ".tsx", ".js", ".jsx"], ".jsx": [".tsx", ".jsx"], ".mjs": [".mts", ".mjs"], ".cjs": [".cts", ".cjs"] };
      const extension = path.posix.extname(base);
      const candidates = emitted[extension] ? emitted[extension].map(ext => stem + ext)
        : /\.[cm]?[jt]sx?$/.test(base) ? [base] : [base, ...extensions.map(ext => base + ext), ...extensions.map(ext => `${base}/index${ext}`)];
      for (const file of candidates) if (files.has(file)) return file;
    }
    return null;
  };
  const targets = value => typeof value === "string" ? [value] : Array.isArray(value)
    ? value.flatMap(targets) : value && typeof value === "object"
      ? Object.entries(value).filter(([key]) => key !== "types").flatMap(([, child]) => targets(child)) : [];
  function resolve(specifier, importer) {
    if (specifier.startsWith(".")) return [resolveFile(path.posix.join(path.posix.dirname(importer), specifier))].filter(Boolean);
    // These are the source aliases in the repository's unit Vitest configs.
    if (specifier.startsWith("@/") && importer.startsWith("ui/")) return [resolveFile(`ui/src/${specifier.slice(2)}`)].filter(Boolean);
    if (specifier === "@paperclip-runner-local/capability") return ["packages/paperclip-runner/src/scenarios/index.ts"].filter(file => files.has(file));
    const name = specifier.startsWith("@") ? specifier.split("/").slice(0, 2).join("/") : specifier.split("/")[0];
    const pkg = packages.get(name);
    if (!pkg) return [];
    const key = specifier === name ? "." : `.${specifier.slice(name.length)}`;
    const exports = pkg.exports;
    let entry = typeof exports === "string" || !exports || !Object.keys(exports).some(key => key.startsWith("."))
      ? key === "." ? exports ?? pkg.module ?? pkg.main ?? "./src/index.ts" : !exports ? key : null : exports[key];
    let wildcard = "";
    if (!entry && exports && typeof exports === "object") for (const pattern of Object.keys(exports).filter(key => key.includes("*")).sort((a, b) => b.length - a.length)) {
      const [prefix, suffix] = pattern.split("*");
      if (key.startsWith(prefix) && key.endsWith(suffix)) {
        entry = exports[pattern]; wildcard = key.slice(prefix.length, suffix ? -suffix.length : undefined); break;
      }
    }
    return [...new Set(targets(entry).map(target => resolveFile(path.posix.join(pkg.directory, target.replaceAll("*", wildcard)))).filter(Boolean))];
  }
  const ownTests = new Map();
  const imports = new Map();
  // Explicit source reads establish guard ownership, but are NOT direct import
  // edges and must not enlarge the per-change DIRECT affected set.
  const readers = new Map();
  for (const test of tracked.filter(unitTestPath)) {
    const basename = path.posix.basename(test).replace(/\.(?:test|spec|node-test|integration)\.[cm]?[jt]sx?$/, "");
    if (!ownTests.has(basename)) ownTests.set(basename, []);
    ownTests.get(basename).push(test);
    const parsed = parseSync(test, readFileSync(path.join(root, test), "utf8"));
    if (parsed.errors.length) throw new Error(`Cannot parse direct test imports: ${test}`);
    for (const input of repositoryFileInputs(path.resolve(root, test), parsed.program).inputs) {
      const source = path.relative(root, input).split(path.sep).join("/");
      if (!files.has(source)) continue;
      if (!readers.has(source)) readers.set(source, new Set());
      readers.get(source).add(test);
    }
    const specifiers = new Set();
    const literal = node => node?.type === "Literal" && typeof node.value === "string";
    function visit(node) {
      if (!node || typeof node !== "object") return;
      if (["ImportDeclaration", "ExportNamedDeclaration", "ExportAllDeclaration", "ImportExpression"].includes(node.type) && literal(node.source)) specifiers.add(node.source.value);
      if (node.type === "TSExternalModuleReference" && literal(node.expression)) specifiers.add(node.expression.value);
      // Literal require and mock/importActual specifiers are direct edges too.
      if (node.type === "CallExpression" && literal(node.arguments?.[0]) &&
        (node.callee?.name === "require" || ["mock", "doMock", "importActual", "importMock"].includes(node.callee?.property?.name))) specifiers.add(node.arguments[0].value);
      for (const value of Object.values(node)) {
        if (Array.isArray(value)) value.forEach(visit);
        else if (value && typeof value === "object" && value.type) visit(value);
      }
    }
    visit(parsed.program);
    for (const specifier of specifiers) for (const source of resolve(specifier, test)) {
      if (!imports.has(source)) imports.set(source, new Set());
      imports.get(source).add(test);
    }
  }
  function testsFor(source) {
    const selected = new Set(imports.get(source) ?? []);
    if (unitTestPath(source) && files.has(source)) selected.add(source);
    if (unitTestPath(source)) return [...selected].sort();
    const basename = path.posix.basename(source).replace(/\.[^/.]+$/, "");
    const directory = path.posix.dirname(source);
    // Colocated and __tests__ at the source directory or an ancestor (for
    // server/src/routes/health.ts -> server/src/__tests__/health.test.ts).
    for (const test of ownTests.get(basename) ?? []) {
      const testDir = path.posix.dirname(test);
      if (testDir === directory || (testDir.endsWith("/__tests__") &&
        (directory === testDir.slice(0, -10) || directory.startsWith(`${testDir.slice(0, -10)}/`)))) selected.add(test);
    }
    return [...selected].sort();
  }
  const guardsFor = source => [...new Set([...testsFor(source), ...(readers.get(source) ?? [])])].sort();
  return { testsFor, guardsFor, imports, readers, tracked };
}

export function selectDirectTests({ changed, ...options }) {
  const index = directTestIndex({ ...options, changed });
  return { kind: "selected", reason: "Own tests and directly importing test files; no transitive closure", selectedFiles: [...new Set(changed.flatMap(index.testsFor))].sort() };
}
