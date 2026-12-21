#!/usr/bin/env node
/**
 * Guards the persisted query cache shape.
 *
 * The manifest holds a hash of the saved key templates and projection
 * constants from ui/src/lib/persisted-query-shape.ts plus
 * QUERY_CACHE_SHAPE_VERSION. Changing any saved key template or projection
 * constant without bumping the version fails the UI build (and this script).
 *
 * Usage:
 *   node scripts/check-persisted-query-shape.mjs            # compare
 *   node scripts/check-persisted-query-shape.mjs --update   # rewrite manifest
 *
 * --update refuses to rewrite changed hashes at the same QUERY_CACHE_SHAPE_VERSION.
 *
 * Payload TypeScript types are listed in PERSISTED_PAYLOAD_ROOTS_PENDING for a
 * later step; this guard hashes saved key templates and projection constants.
 */
import { createHash } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, relative, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const shapeModulePath = resolve(repoRoot, "ui/src/lib/persisted-query-shape.ts");
const manifestPath = resolve(repoRoot, "ui/src/lib/persisted-query-shape.manifest.json");
const UPDATE_FLAG = "--update";

const sha256 = value => `sha256:${createHash("sha256").update(value).digest("hex")}`;
const sortedUnique = values => [...new Set(values)].sort();

function sortJson(value) {
  if (Array.isArray(value)) return value.map(sortJson);
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map(key => [key, sortJson(value[key])]));
  }
  return value;
}

const canonicalJson = value => JSON.stringify(sortJson(value));
const hashJson = value => sha256(canonicalJson(value));
const templateString = template => `${template.id}:${template.tokens.map(token => String(token)).join("/")}`;

async function loadShapeModule() {
  return import(pathToFileURL(shapeModulePath).href);
}

export async function computeLiveManifest() {
  const shape = await loadShapeModule();
  const templates = shape.SAVED_KEY_TEMPLATES.map(template => ({
    id: template.id,
    scope: template.scope,
    tokens: [...template.tokens],
  }));
  const pendingRoots = shape.PERSISTED_PAYLOAD_ROOTS_PENDING
    .map(root => ({ keyTemplate: root.keyTemplate, typeName: root.typeName, source: root.source }))
    .sort((a, b) => a.keyTemplate.localeCompare(b.keyTemplate) || a.typeName.localeCompare(b.typeName) || a.source.localeCompare(b.source));
  return {
    shapeVersion: shape.QUERY_CACHE_SHAPE_VERSION,
    savedKeyTemplates: templates.map(templateString),
    shapes: {},
    projection: {
      excludedFieldsHash: hashJson(sortedUnique(shape.PERSISTED_EXCLUDED_FIELDS)),
      chatExcludedFieldsHash: hashJson(sortedUnique(shape.CHAT_EXCLUDED_FIELDS)),
      adapterConfigAllowlistHash: hashJson({
        fields: sortedUnique(shape.ADAPTER_CONFIG_DISPLAY_FIELDS),
        booleans: sortedUnique(shape.ADAPTER_CONFIG_DISPLAY_BOOLEANS),
      }),
      limitsHash: hashJson({
        QUERY_CACHE_MAX_AGE: shape.QUERY_CACHE_MAX_AGE,
        QUERY_CACHE_MAX_ISSUES: shape.QUERY_CACHE_MAX_ISSUES,
        MAX_LINK_PREVIEWS: shape.MAX_LINK_PREVIEWS,
        MAX_RECORD_BYTES: shape.MAX_RECORD_BYTES,
        SAVED_TASK_CHAT_MAX_COMMENTS: shape.SAVED_TASK_CHAT_MAX_COMMENTS,
        SAVED_TASK_CHAT_MAX_COMMENTS_BYTES: shape.SAVED_TASK_CHAT_MAX_COMMENTS_BYTES,
        SAVED_TASK_CHAT_MAX_TASK_BYTES: shape.SAVED_TASK_CHAT_MAX_TASK_BYTES,
        SAVED_TASK_CHAT_MAX_BYTES: shape.SAVED_TASK_CHAT_MAX_BYTES,
        LEGACY_INBOX_DISPLAY_LIMIT: shape.LEGACY_INBOX_DISPLAY_LIMIT,
        PERSISTED_INFINITE_PAGE_LIMIT: shape.PERSISTED_INFINITE_PAGE_LIMIT,
      }),
      scopeTemplatesHash: hashJson(templates),
    },
    payloadRootsPending: pendingRoots,
  };
}

function shellQuotes(value) {
  return typeof value === "string" ? value : JSON.stringify(value);
}

export function diffManifest(manifest, live) {
  const diffs = [];
  const savedTemplates = Array.isArray(manifest.savedKeyTemplates) ? manifest.savedKeyTemplates : [];
  if (JSON.stringify(savedTemplates) !== JSON.stringify(live.savedKeyTemplates)) {
    const added = live.savedKeyTemplates.filter(template => !savedTemplates.includes(template));
    const removed = savedTemplates.filter(template => !live.savedKeyTemplates.includes(template));
    if (added.length) diffs.push(`savedKeyTemplates added: ${added.join(", ")}`);
    if (removed.length) diffs.push(`savedKeyTemplates removed: ${removed.join(", ")}`);
    if (!added.length && !removed.length) diffs.push("savedKeyTemplates order or duplicates changed");
  }
  const manifestShapes = manifest.shapes ?? {};
  for (const name of [...new Set([...Object.keys(manifestShapes), ...Object.keys(live.shapes)])].sort()) {
    const previous = manifestShapes[name]?.hash;
    const next = live.shapes[name]?.hash;
    if (previous !== next) diffs.push(`shapes.${name}.hash: ${shellQuotes(previous ?? "<missing>")} -> ${shellQuotes(next ?? "<removed>")}`);
  }
  const manifestProjection = manifest.projection ?? {};
  for (const name of [...new Set([...Object.keys(manifestProjection), ...Object.keys(live.projection)])].sort()) {
    const previous = manifestProjection[name];
    const next = live.projection[name];
    if (previous !== next) diffs.push(`projection.${name}: ${shellQuotes(previous ?? "<missing>")} -> ${shellQuotes(next ?? "<removed>")}`);
  }
  return diffs;
}

export async function checkPersistedQueryShape() {
  const live = await computeLiveManifest();
  if (!existsSync(manifestPath)) {
    return {
      ok: false,
      message: `Persisted query shape manifest is missing at ${relative(repoRoot, manifestPath)}; run node scripts/check-persisted-query-shape.mjs --update and commit the manifest.`,
    };
  }
  let manifest;
  try {
    manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  } catch (error) {
    return {
      ok: false,
      message: `Persisted query shape manifest at ${relative(repoRoot, manifestPath)} is not valid JSON: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
  if (manifest.shapeVersion !== live.shapeVersion) {
    return {
      ok: false,
      message: `manifest not regenerated for the new shape version (manifest ${manifest.shapeVersion}, QUERY_CACHE_SHAPE_VERSION ${live.shapeVersion}); run node scripts/check-persisted-query-shape.mjs --update and commit the manifest.`,
    };
  }
  const diffs = diffManifest(manifest, live);
  if (diffs.length) {
    return {
      ok: false,
      message: [
        "persisted saved shape changed; bump QUERY_CACHE_SHAPE_VERSION, then run node scripts/check-persisted-query-shape.mjs --update.",
        ...diffs.map(diff => `  - ${diff}`),
      ].join("\n"),
    };
  }
  return { ok: true, message: `Persisted query shape matches manifest (shape version ${live.shapeVersion}).` };
}

export async function updatePersistedQueryShapeManifest() {
  const live = await computeLiveManifest();
  if (existsSync(manifestPath)) {
    let manifest = null;
    try {
      manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
    } catch {
      manifest = null;
    }
    if (manifest && manifest.shapeVersion === live.shapeVersion) {
      const diffs = diffManifest(manifest, live);
      if (diffs.length) {
        return {
          ok: false,
          message: [
            `Refusing to update the persisted query shape manifest at shape version ${live.shapeVersion}: saved shape changed. Bump QUERY_CACHE_SHAPE_VERSION in ui/src/lib/persisted-query-shape.ts, then run node scripts/check-persisted-query-shape.mjs --update.`,
            ...diffs.map(diff => `  - ${diff}`),
          ].join("\n"),
        };
      }
    }
  }
  writeFileSync(manifestPath, `${JSON.stringify(live, null, 2)}\n`);
  return { ok: true, message: `Wrote ${relative(repoRoot, manifestPath)} (shape version ${live.shapeVersion}).` };
}

async function main() {
  const update = process.argv.includes(UPDATE_FLAG);
  const result = update ? await updatePersistedQueryShapeManifest() : await checkPersistedQueryShape();
  if (result.ok) console.log(result.message);
  else {
    console.error(result.message);
    process.exitCode = 1;
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main();
}
