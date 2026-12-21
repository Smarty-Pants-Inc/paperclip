import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { parseSync } from "oxc-parser";
import { describe, expect, it } from "vitest";

/**
 * Static guard for the global multi-table row-lock order:
 *
 *     issues -> native_run_finalizations -> heartbeat_runs
 *
 * It scans every production transaction callback in server/src, records the
 * first row lock taken per target table in source order (SELECT ... FOR
 * UPDATE/SHARE/NO KEY UPDATE, UPDATE, DELETE, and raw SQL), and fails when any
 * pair is locked out of that order. Remaining LOCK-2/LOCK-3 paths are listed in
 * KNOWN_VIOLATIONS; that allow-list may only shrink (the second test rejects
 * stale entries).
 */

const REPO_ROOT = path.resolve(import.meta.dirname, "../../..");
const SERVER_SRC = path.join(REPO_ROOT, "server/src");

const GLOBAL_ORDER = ["issues", "native_run_finalizations", "heartbeat_runs"] as const;
type LockTable = (typeof GLOBAL_ORDER)[number];

const TABLE_ALIASES: Record<string, LockTable> = {
  issues: "issues",
  heartbeatRuns: "heartbeat_runs",
  nativeRunFinalizations: "native_run_finalizations",
};
const RAW_TABLES = new Set<string>(Object.values(TABLE_ALIASES));

const PAIR_RULES = [
  { kind: "LOCK-1", earlier: "heartbeat_runs", later: "issues", order: "heartbeat_runs -> issues" },
  { kind: "LOCK-2", earlier: "native_run_finalizations", later: "issues", order: "native_run_finalizations -> issues" },
  { kind: "LOCK-3", earlier: "heartbeat_runs", later: "native_run_finalizations", order: "heartbeat_runs -> native_run_finalizations" },
] as const satisfies ReadonlyArray<{
  kind: "LOCK-1" | "LOCK-2" | "LOCK-3";
  earlier: LockTable;
  later: LockTable;
  order: string;
}>;

// Known violations that remain for later lock-order work (LOCK-2/LOCK-3).
// This list may only shrink: delete an entry as soon as its path is fixed.
const KNOWN_VIOLATIONS = new Set<string>([
  // LOCK-2: native_run_finalizations before issues
  "server/src/services/heartbeat/configuration-supersession.ts|native_run_finalizations -> issues|requeueConfigurationSupersession",
  "server/src/services/heartbeat/configuration-supersession.ts|native_run_finalizations -> issues|recordConfigurationRecoveryFailure",
  "server/src/services/native-runtime/automatic-completion-reviews.ts|native_run_finalizations -> issues|dismissCandidates",
  "server/src/services/native-runtime/completed-turn-cleanup-hold-settlement.ts|native_run_finalizations -> issues|settleCompletedTurnCleanupHolds",
  "server/src/services/native-runtime/native-recovery-notices.ts|native_run_finalizations -> issues|resolveCommittedNativeRecoveryNotices",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|endSupersededNativeFinalizationRuns",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recordRetryableFailure",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recoverCommittedNativeChatResponseInScope",
  "server/src/services/native-runtime/native-run-finalizer.ts|native_run_finalizations -> issues|recoverCommittedNativeReviewResponse",
  "server/src/services/native-runtime/native-stopped-session-publication.ts|native_run_finalizations -> issues|publishStoppedNativeSession",
  "server/src/services/native-runtime/native-workspace-owner-recovery.ts|native_run_finalizations -> issues|resumeNativeWorkspaceAfterOwnerStop",
  "server/src/services/native-runtime/obsolete-policy-reviews.ts|native_run_finalizations -> issues|dismissCandidates",
  "server/src/services/native-runtime/status-decision-committer.ts|native_run_finalizations -> issues|commitNativeStatusDecision",
  "server/src/services/workspace-recovery-fallback.ts|native_run_finalizations -> issues|continueFromLastSavedWorkspace",
  // LOCK-3: heartbeat_runs before native_run_finalizations
  "server/src/services/heartbeat/run-control.ts|heartbeat_runs -> native_run_finalizations|applyTaskWriteRevocation",
  "server/src/services/native-runtime/native-cancellation-request.ts|heartbeat_runs -> native_run_finalizations|claimCancellationRequest",
  "server/src/services/native-runtime/native-harness-backup-source-absence.ts|heartbeat_runs -> native_run_finalizations|recordNativeHarnessBackupSourceAbsence",
  "server/src/services/native-runtime/native-recovery-preparation-failure.ts|heartbeat_runs -> native_run_finalizations|settleFailedNativeRecoveryPreparation",
  "server/src/services/native-runtime/native-restart-recovery.ts|heartbeat_runs -> native_run_finalizations|claimNativeRestartRecoveries",
  "server/src/services/native-runtime/native-restart-recovery.ts|heartbeat_runs -> native_run_finalizations|boundAwaitingEvidence",
  "server/src/services/native-runtime/native-session-executor.ts|heartbeat_runs -> native_run_finalizations|defer",
  "server/src/services/native-runtime/native-session-executor.ts|heartbeat_runs -> native_run_finalizations|runStop",
  "server/src/services/native-runtime/paperclip-control-plane-port.ts|heartbeat_runs -> native_run_finalizations|completeRun",
]);

type Violation = {
  kind: "LOCK-1" | "LOCK-2" | "LOCK-3";
  order: string;
  file: string;
  line: number;
  lockLine: number;
  first: Partial<Record<LockTable, number>>;
  key: string;
};

type LockEvent = { idx: number; table: LockTable; method: string };

function walkSourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === "node_modules" || entry.name === "__tests__" || entry.name === "__fixtures__") continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...walkSourceFiles(full));
    } else if (
      /\.tsx?$/.test(entry.name)
      && !/\.test\.tsx?$/.test(entry.name)
      && !entry.name.endsWith(".d.ts")
      && !entry.name.endsWith(".test-support.ts")
      && !entry.name.endsWith(".test-worker.ts")
      && !entry.name.endsWith(".helper.ts")
    ) {
      out.push(full);
    }
  }
  return out;
}

const lineAt = (src: string, idx: number) => src.slice(0, idx).split("\n").length;

function scanBalanced(src: string, open: number, openChar = "(", closeChar = ")"): number {
  let depth = 0;
  let i = open;
  let inStr: string | null = null;
  let inTpl = false;
  let inLine = false;
  let inBlock = false;
  for (; i < src.length; i += 1) {
    const ch = src[i];
    const next = src[i + 1];
    if (inLine) {
      if (ch === "\n") inLine = false;
      continue;
    }
    if (inBlock) {
      if (ch === "*" && next === "/") {
        inBlock = false;
        i += 1;
      }
      continue;
    }
    if (inStr) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === inStr) inStr = null;
      continue;
    }
    if (inTpl) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === "`") {
        inTpl = false;
        continue;
      }
      if (ch === "$" && next === "{") {
        let d = 1;
        let j = i + 2;
        let s2: string | null = null;
        let t2 = false;
        let l2 = false;
        let b2 = false;
        for (; j < src.length && d > 0; j += 1) {
          const cc = src[j];
          const nn = src[j + 1];
          if (l2) {
            if (cc === "\n") l2 = false;
            continue;
          }
          if (b2) {
            if (cc === "*" && nn === "/") {
              b2 = false;
              j += 1;
            }
            continue;
          }
          if (s2) {
            if (cc === "\\") {
              j += 1;
              continue;
            }
            if (cc === s2) s2 = null;
            continue;
          }
          if (t2) {
            if (cc === "\\") {
              j += 1;
              continue;
            }
            if (cc === "`") t2 = false;
            continue;
          }
          if (cc === "/" && nn === "/") {
            l2 = true;
            j += 1;
            continue;
          }
          if (cc === "/" && nn === "*") {
            b2 = true;
            j += 1;
            continue;
          }
          if (cc === '"' || cc === "'") {
            s2 = cc;
            continue;
          }
          if (cc === "`") {
            t2 = true;
            continue;
          }
          if (cc === "{") d += 1;
          else if (cc === "}") d -= 1;
        }
        i = j - 1;
      }
      continue;
    }
    if (ch === "/" && next === "/") {
      inLine = true;
      i += 1;
      continue;
    }
    if (ch === "/" && next === "*") {
      inBlock = true;
      i += 1;
      continue;
    }
    if (ch === '"' || ch === "'") {
      inStr = ch;
      continue;
    }
    if (ch === "`") {
      inTpl = true;
      continue;
    }
    if (ch === openChar) depth += 1;
    else if (ch === closeChar) {
      depth -= 1;
      if (depth === 0) return i;
    }
  }
  return -1;
}

function importAliases(src: string): Map<string, LockTable> {
  const aliases = new Map<string, LockTable>();
  for (const match of src.matchAll(/import\s*\{([\s\S]*?)\}\s*from\s*["']@paperclipai\/db["']/g)) {
    for (const rawPart of match[1]!.split(",")) {
      const part = rawPart.trim();
      if (!part) continue;
      const am = part.match(/^([A-Za-z_$][\w$]*)(?:\s+as\s+([A-Za-z_$][\w$]*))?$/);
      if (!am) continue;
      const original = am[1]!;
      const local = am[2] ?? original;
      const table = TABLE_ALIASES[original];
      if (table) aliases.set(local, table);
    }
  }
  return aliases;
}

function tableFromExpr(expr: string, aliases: Map<string, LockTable>): LockTable | null {
  const name = expr.trim();
  if (TABLE_ALIASES[name]) return TABLE_ALIASES[name]!;
  return aliases.get(name) ?? null;
}

function normalizeSqlIdentifier(value: string): string {
  const parts = value.split(".").map((part) => part.trim().replace(/^"|"$/g, ""));
  return parts[parts.length - 1]!;
}

function rawSqlLocks(template: string, aliases: Map<string, LockTable>): LockTable[] {
  let decoded = "";
  let i = 0;
  while (i < template.length) {
    const ch = template[i]!;
    if (ch === "\\") {
      decoded += template[i + 1] ?? "";
      i += 2;
      continue;
    }
    if (ch === "$" && template[i + 1] === "{") {
      let d = 1;
      let j = i + 2;
      let str: string | null = null;
      let tpl = false;
      let line = false;
      let block = false;
      for (; j < template.length; j += 1) {
        const cc = template[j]!;
        const nn = template[j + 1];
        if (line) {
          if (cc === "\n") line = false;
          continue;
        }
        if (block) {
          if (cc === "*" && nn === "/") {
            block = false;
            j += 1;
          }
          continue;
        }
        if (str) {
          if (cc === "\\") {
            j += 1;
            continue;
          }
          if (cc === str) str = null;
          continue;
        }
        if (tpl) {
          if (cc === "\\") {
            j += 1;
            continue;
          }
          if (cc === "`") tpl = false;
          continue;
        }
        if (cc === "/" && nn === "/") {
          line = true;
          j += 1;
          continue;
        }
        if (cc === "/" && nn === "*") {
          block = true;
          j += 1;
          continue;
        }
        if (cc === '"' || cc === "'") {
          str = cc;
          continue;
        }
        if (cc === "`") {
          tpl = true;
          continue;
        }
        if (cc === "{") d += 1;
        else if (cc === "}") {
          d -= 1;
          if (d === 0) break;
        }
      }
      const expr = template.slice(i + 2, j).trim();
      let replaced = " __param__ ";
      const simple = expr.match(/^([A-Za-z_$][\w$]*)(?:\s*\.\s*[A-Za-z_$][\w$]*)?$/);
      if (simple) {
        const table = tableFromExpr(simple[1]!, aliases);
        if (table) {
          replaced = expr.slice(simple[1]!.length).trimStart().startsWith(".")
            ? ` ${table}.__col__ `
            : ` ${table} `;
        }
      }
      decoded += replaced;
      i = j + 1;
      continue;
    }
    decoded += ch;
    i += 1;
  }

  const events: Array<{ order: number; table: LockTable }> = [];
  const statements = decoded.split(";");
  statements.forEach((stmt, statementIndex) => {
    const text = stmt.replace(/--[^\n]*/g, " ").replace(/\/\*[\s\S]*?\*\//g, " ");
    for (const match of text.matchAll(/\b(update|delete\s+from)\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?("?[a-z_][\w]*"?)/gi)) {
      const table = normalizeSqlIdentifier(match[2]!);
      if (RAW_TABLES.has(table)) events.push({ order: statementIndex * 1000 + match.index! / 100000, table: table as LockTable });
    }
    const forPattern = /\bfor\s+(no\s+key\s+update|key\s+share|update|share)\b(?:\s+of\s+([a-z_][\w]*(?:\s*,\s*[a-z_][\w]*)*))?/gi;
    for (const match of text.matchAll(forPattern)) {
      const before = text.slice(0, match.index);
      const tables: string[] = [];
      const aliasMap = new Map<string, string>();
      const tablePattern = /\b(?:from|join)\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?("?[a-z_][\w]*"?)(?:\s+(?:as\s+)?([a-z_][\w]*))?/gi;
      for (const tableMatch of before.matchAll(tablePattern)) {
        const table = normalizeSqlIdentifier(tableMatch[1]!);
        const alias = tableMatch[2]?.toLowerCase();
        if (alias && !["where", "join", "left", "right", "inner", "outer", "full", "cross", "on", "using", "group", "order", "limit", "for", "union", "and", "or", "set", "values"].includes(alias)) {
          aliasMap.set(alias, table);
        }
        tables.push(table);
      }
      const lockedTables = match[2]
        ? match[2].split(",").map((part) => aliasMap.get(part.trim().toLowerCase()) ?? normalizeSqlIdentifier(part))
        : tables;
      for (const table of lockedTables) {
        if (RAW_TABLES.has(table)) events.push({ order: statementIndex * 1000 + match.index! / 100000, table: table as LockTable });
      }
    }
  });
  return events.sort((a, b) => a.order - b.order).map((event) => event.table);
}

function locksInCallback(
  src: string,
  bodyStart: number,
  bodyEnd: number,
  txName: string,
  aliases: Map<string, LockTable>,
): LockEvent[] {
  const text = src.slice(bodyStart, bodyEnd);
  const base = bodyStart;
  const events: LockEvent[] = [];

  const handles = new Set([txName]);
  let changed = true;
  while (changed) {
    changed = false;
    for (const match of text.matchAll(/\b(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(?:await\s+)?([A-Za-z_$][\w$]*)\b/g)) {
      if (handles.has(match[2]!) && !handles.has(match[1]!)) {
        handles.add(match[1]!);
        changed = true;
      }
    }
  }
  const handlePattern = [...handles].map((handle) => handle.replace(/\$/g, "\\$")).join("|");
  const opRe = new RegExp(`\\b(?:${handlePattern})\\s*\\.\\s*(select|update|delete|execute)\\b`, "g");
  let op: RegExpExecArray | null;
  while ((op = opRe.exec(text))) {
    const method = op[1]!;
    const absIdx = base + op.index;
    if (method === "update" || method === "delete") {
      const after = text.slice(op.index + op[0].length);
      const tableMatch = after.match(/^\s*\(\s*([A-Za-z_$][\w$]*)/);
      if (tableMatch) {
        const table = tableFromExpr(tableMatch[1]!, aliases);
        if (table) events.push({ idx: absIdx, table, method });
      }
    } else if (method === "select") {
      let k = op.index + op[0].length;
      let depth = 0;
      const tables: LockTable[] = [];
      let inStr: string | null = null;
      let inTpl = false;
      let inLine = false;
      let inBlock = false;
      for (; k < text.length; k += 1) {
        const ch = text[k];
        const next = text[k + 1];
        if (inLine) {
          if (ch === "\n") inLine = false;
          continue;
        }
        if (inBlock) {
          if (ch === "*" && next === "/") {
            inBlock = false;
            k += 1;
          }
          continue;
        }
        if (inStr) {
          if (ch === "\\") {
            k += 1;
            continue;
          }
          if (ch === inStr) inStr = null;
          continue;
        }
        if (inTpl) {
          if (ch === "\\") {
            k += 1;
            continue;
          }
          if (ch === "`") inTpl = false;
          continue;
        }
        if (ch === "/" && next === "/") {
          inLine = true;
          k += 1;
          continue;
        }
        if (ch === "/" && next === "*") {
          inBlock = true;
          k += 1;
          continue;
        }
        if (ch === '"' || ch === "'") {
          inStr = ch;
          continue;
        }
        if (ch === "`") {
          inTpl = true;
          continue;
        }
        if (ch === "(") depth += 1;
        else if (ch === ")") depth -= 1;
        if (depth === 0 && ch === ";") break;
        if (depth === 0 && ch === "." && /[A-Za-z_$]/.test(text[k + 1] ?? "")) {
          const rest = text.slice(k + 1);
          const tableChain = rest.match(/^(from|innerJoin|leftJoin|rightJoin|fullJoin|join)\s*\(/);
          if (tableChain) {
            const openParen = k + 1 + tableChain[0].length - 1;
            const closeParen = scanBalanced(text, openParen);
            if (closeParen > 0) {
              const inside = text.slice(openParen + 1, closeParen).trim();
              const idMatch = inside.match(/^([A-Za-z_$][\w$]*)/);
              if (idMatch) {
                const table = tableFromExpr(idMatch[1]!, aliases);
                if (table && !tables.includes(table)) tables.push(table);
              }
            }
          }
          const forChain = rest.match(/^for\s*\(/);
          if (forChain) {
            const openParen = k + 1 + forChain[0].length - 1;
            const closeParen = scanBalanced(text, openParen);
            if (closeParen > 0) {
              const inside = text.slice(openParen + 1, closeParen);
              const modeMatch = inside.match(/["']([^"']+)["']/);
              if (modeMatch && /^(update|share|no key update|key share)$/i.test(modeMatch[1]!)) {
                let locked: LockTable[] = tables;
                const ofMatch = inside.match(/\bof\s*:\s*\[?\s*([A-Za-z_$][\w$]*)/);
                if (ofMatch) {
                  const only = tableFromExpr(ofMatch[1]!, aliases);
                  locked = only ? [only] : [];
                }
                locked.forEach((table, tableIndex) => {
                  events.push({ idx: base + k + tableIndex / 1000, table, method: `select for ${modeMatch[1]}` });
                });
              }
            }
          }
        }
      }
      opRe.lastIndex = k;
    } else if (method === "execute") {
      let j = op.index + op[0].length;
      while (j < text.length && /\s/.test(text[j]!)) j += 1;
      if (text[j] !== "(") continue;
      const closeParen = scanBalanced(text, j);
      if (closeParen < 0) continue;
      const arg = text.slice(j + 1, closeParen);
      const backtick = arg.indexOf("`");
      if (backtick < 0) continue;
      let k = backtick + 1;
      let template = "";
      while (k < arg.length) {
        const ch = arg[k]!;
        if (ch === "\\") {
          template += ch + (arg[k + 1] ?? "");
          k += 2;
          continue;
        }
        if (ch === "`") break;
        if (ch === "$" && arg[k + 1] === "{") {
          let d = 1;
          template += "${";
          k += 2;
          while (k < arg.length && d > 0) {
            if (arg[k] === "{") d += 1;
            else if (arg[k] === "}") d -= 1;
            template += arg[k];
            k += 1;
          }
          continue;
        }
        template += ch;
        k += 1;
      }
      const rawLocks = rawSqlLocks(template, aliases);
      rawLocks.forEach((table, lockIndex) => {
        events.push({ idx: base + op!.index + lockIndex / 1000, table, method: "raw sql" });
      });
      opRe.lastIndex = op.index + closeParen;
    }
  }
  events.sort((a, b) => a.idx - b.idx);
  return events;
}

const FUNCTION_PATTERNS = [
  /\bfunction\s+([A-Za-z_$][\w$]*)/,
  /\bconst\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?\(/,
  /\bconst\s+([A-Za-z_$][\w$]*)\s*=\s*async\b/,
];
function enclosingFunctionName(lines: string[], lineIndex: number): string {
  for (let i = lineIndex; i >= 0; i -= 1) {
    const line = lines[i]!;
    for (const pattern of FUNCTION_PATTERNS) {
      const match = line.match(pattern);
      if (match) return match[1]!;
    }
    const method = line.match(/^\s*(?:async\s+)?([A-Za-z_$][\w$]*)\s*\([^)]*\)\s*(?::[^{]+)?\{\s*$/);
    if (method && !["if", "for", "while", "switch", "catch", "return"].includes(method[1]!)) return method[1]!;
  }
  return "module";
}

function findViolations(): Violation[] {
  const violations: Omit<Violation, "key">[] = [];
  for (const file of walkSourceFiles(SERVER_SRC)) {
    const src = readFileSync(file, "utf8");
    if (!src.includes(".transaction")) continue;
    const aliases = importAliases(src);
    const lines = src.split("\n");
    const relativeFile = path.relative(REPO_ROOT, file).split(path.sep).join("/");
    const transactionRe = /\.transaction\s*\(/g;
    let txMatch: RegExpExecArray | null;
    while ((txMatch = transactionRe.exec(src))) {
      const open = src.indexOf("(", txMatch.index + ".transaction".length);
      const close = scanBalanced(src, open);
      if (close < 0) continue;
      const arg = src.slice(open + 1, close);
      let txName: string;
      let bodyStartAbs: number;
      let bodyEndAbs: number;
      const arrow = arg.match(/(?:async\s*)?\(?\s*([A-Za-z_$][\w$]*)\s*(?::\s*[^,)=]+)?\s*(?:,[^)]*)?\)?\s*=>/);
      if (arrow) {
        txName = arrow[1]!;
        const arrowEnd = open + 1 + arrow.index! + arrow[0].length;
        let j = arrowEnd;
        while (j < close && /\s/.test(src[j]!)) j += 1;
        if (src[j] === "{") {
          const bodyEnd = scanBalanced(src, j, "{", "}");
          if (bodyEnd < 0 || bodyEnd > close) continue;
          bodyStartAbs = j + 1;
          bodyEndAbs = bodyEnd;
        } else {
          bodyStartAbs = j;
          bodyEndAbs = close;
        }
      } else {
        const fn = arg.match(/\bfunction\s*(?:[A-Za-z_$][\w$]*)?\s*\(\s*([A-Za-z_$][\w$]*)/);
        if (!fn) continue;
        txName = fn[1]!;
        const fnOffset = open + 1 + fn.index!;
        const pOpen = src.indexOf("(", fnOffset);
        const pClose = scanBalanced(src, pOpen);
        let j = pClose + 1;
        while (j < close && /\s/.test(src[j]!)) j += 1;
        if (src[j] !== "{") continue;
        const bodyEnd = scanBalanced(src, j, "{", "}");
        if (bodyEnd < 0 || bodyEnd > close) continue;
        bodyStartAbs = j + 1;
        bodyEndAbs = bodyEnd;
      }
      const events = locksInCallback(src, bodyStartAbs, bodyEndAbs, txName, aliases);
      const first = new Map<LockTable, LockEvent>();
      for (const event of events) {
        if (!first.has(event.table)) first.set(event.table, event);
      }
      const transactionLine = lineAt(src, txMatch.index);
      const firstLines: Partial<Record<LockTable, number>> = {};
      for (const [table, event] of first) firstLines[table] = lineAt(src, event.idx);
      for (const rule of PAIR_RULES) {
        const earlier = first.get(rule.earlier);
        const later = first.get(rule.later);
        if (!earlier || !later) continue;
        if (earlier.idx >= later.idx) continue;
        violations.push({
          kind: rule.kind,
          order: rule.order,
          file: relativeFile,
          line: transactionLine,
          lockLine: lineAt(src, earlier.idx),
          first: firstLines,
        });
      }
    }
  }

  // Stable keys for the shrinking allow-list: file + order + enclosing function.
  // Duplicate keys in one function fall back to the transaction line.
  const keyCounts = new Map<string, number>();
  for (const violation of violations) {
    const lines = readFileSync(path.join(REPO_ROOT, violation.file), "utf8").split("\n");
    const baseKey = `${violation.file}|${violation.order}|${enclosingFunctionName(lines, violation.line - 1)}`;
    keyCounts.set(baseKey, (keyCounts.get(baseKey) ?? 0) + 1);
  }
  const seen = new Map<string, number>();
  const keyed: Violation[] = violations.map((violation) => {
    const lines = readFileSync(path.join(REPO_ROOT, violation.file), "utf8").split("\n");
    const baseKey = `${violation.file}|${violation.order}|${enclosingFunctionName(lines, violation.line - 1)}`;
    if ((keyCounts.get(baseKey) ?? 0) > 1) {
      const index = (seen.get(baseKey) ?? 0) + 1;
      seen.set(baseKey, index);
      return { ...violation, key: `${baseKey}#${index}` };
    }
    return { ...violation, key: baseKey };
  });
  return keyed.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line || a.kind.localeCompare(b.kind));
}

function formatViolationList(violations: readonly Violation[]): string {
  return violations
    .map((violation) => {
      const locks = Object.entries(violation.first)
        .map(([table, line]) => `${table}:${line}`)
        .join(", ");
      return `${violation.kind} ${violation.order} ${violation.file}:${violation.line} (first locks: ${locks})`;
    })
    .join("\n");
}


/**
 * Issue-row order guard: every transaction that locks more than one
 * `issues` row must take those row locks in ascending `issues.id` order.
 *
 * It checks:
 *  - multi-row Drizzle `SELECT ... FOR UPDATE/...` on issues needs `ORDER BY issues.id`
 *  - raw SQL locks/updates/deletes on issues need `ORDER BY ...id` or a prior
 *    ordered issue lock in the same transaction/function scope
 *  - set Drizzle updates/deletes on issues need a prior ordered issue lock
 *  - a loop that locks a different issue per iteration must sort its ids first
 *
 * Remaining known violations (if any) live in KNOWN_ISSUE_ORDER_VIOLATIONS and
 * that allow-list may only shrink.
 */
import type { Node } from "oxc-parser";

type IssueOrderViolation = {
  kind: "set-lock" | "set-update" | "raw-sql" | "loop";
  file: string;
  line: number;
  detail: string;
  key: string;
};

const KNOWN_ISSUE_ORDER_VIOLATIONS = new Set<string>([]);

const LOCK_MODES = /^(update|no key update|share|key share)$/i;

function oxcPropName(node: any): string | null {
  if (!node) return null;
  if (node.type === "ChainExpression") return oxcPropName(node.expression);
  if (node.type === "MemberExpression" && !node.computed && node.property?.type === "Identifier") {
    return node.property.name;
  }
  return null;
}

function walkAst(root: any, visit: (node: any) => void) {
  const stack: any[] = [root];
  while (stack.length) {
    const node = stack.pop();
    if (!node || typeof node !== "object") continue;
    if (typeof node.type === "string") visit(node);
    for (const key of Object.keys(node)) {
      if (key === "start" || key === "end" || key === "parent") continue;
      const value = node[key];
      if (Array.isArray(value)) {
        for (const child of value) if (child && typeof child.type === "string") stack.push(child);
      } else if (value && typeof value.type === "string") {
        stack.push(value);
      }
    }
  }
}

function issueLocalsFor(program: any): Set<string> {
  const locals = new Set<string>(["issues", "issuesTable"]);
  for (const stmt of program.body ?? []) {
    if (stmt.type !== "ImportDeclaration" || stmt.source?.value !== "@paperclipai/db") continue;
    for (const spec of stmt.specifiers ?? []) {
      const imported = spec.imported?.name ?? spec.local?.name;
      if (imported === "issues" || imported === "issuesTable") locals.add(spec.local?.name ?? imported);
    }
  }
  return locals;
}

function issueQueryInfo(call: any, src: string, issueLocals: Set<string>) {
  let cur = call;
  let from: string | null = null;
  let where: string | null = null;
  let orderBy: string | null = null;
  let limit: string | null = null;
  while (cur && cur.type === "CallExpression") {
    const callee = cur.callee;
    if (callee?.type !== "MemberExpression") break;
    const prop = callee.property?.name;
    const args = cur.arguments ?? [];
    if (prop === "from") from = args[0] ? src.slice(args[0].start, args[0].end) : null;
    if (prop === "where") where = args.map((a: any) => src.slice(a.start, a.end)).join(", ");
    if (prop === "orderBy") orderBy = args.map((a: any) => src.slice(a.start, a.end)).join(", ");
    if (prop === "limit") limit = args.map((a: any) => src.slice(a.start, a.end)).join(", ");
    let object = callee.object;
    while (object?.type === "ChainExpression") object = object.expression;
    if (object?.type === "CallExpression") cur = object;
    else break;
  }
  if (!from) return null;
  const ident = from.trim();
  if (!issueLocals.has(ident)) return null;
  return { from, where, orderBy, limit };
}

function isSingleIssuePredicate(
  where: string | null,
  issueLocals: Set<string>,
  defs: Map<string, string>,
): boolean {
  if (!where) return false;
  const hasEq = (text: string) => [...issueLocals].some((name) =>
    new RegExp(`\\beq\\(\\s*${name}\\.id\\s*,`).test(text));
  const hasIdInArray = (text: string) => [...issueLocals].some((name) =>
    new RegExp(`\\binArray\\(\\s*${name}\\.id\\b`).test(text));
  if (hasEq(where) && !hasIdInArray(where)) return true;
  const name = where.trim().match(/^([A-Za-z_$][\w$]*)\b/)?.[1];
  if (!name) return false;
  const def = defs.get(name);
  return Boolean(def && hasEq(def) && !hasIdInArray(def));
}

function ordersByIssueId(orderBy: string | null, issueLocals: Set<string>): boolean {
  if (!orderBy) return false;
  const names = [...issueLocals];
  const hasId = names.some((name) => new RegExp(`(?:^|[^\\w$])${name}\\.id\\b`).test(orderBy));
  if (!hasId) return false;
  return !names.some((name) => new RegExp(`\\bdesc\\(\\s*${name}\\.id\\b`).test(orderBy));
}

type SqlTemplate = { text: string; start: number };

function extractSqlTemplates(src: string): SqlTemplate[] {
  const out: SqlTemplate[] = [];
  let i = 0;
  let inLine = false;
  let inBlock = false;
  let quote: string | null = null;
  while (i < src.length) {
    const ch = src[i]!;
    const next = src[i + 1];
    if (inLine) {
      if (ch === "\n") inLine = false;
      i += 1;
      continue;
    }
    if (inBlock) {
      if (ch === "*" && next === "/") {
        inBlock = false;
        i += 2;
      } else i += 1;
      continue;
    }
    if (quote) {
      if (ch === "\\") {
        i += 2;
        continue;
      }
      if (ch === quote) quote = null;
      i += 1;
      continue;
    }
    if (ch === "/" && next === "/") {
      inLine = true;
      i += 2;
      continue;
    }
    if (ch === "/" && next === "*") {
      inBlock = true;
      i += 2;
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      i += 1;
      continue;
    }
    if (ch === "s" && src.slice(i, i + 3) === "sql") {
      const before = i > 0 ? src[i - 1]! : "";
      if (/[A-Za-z0-9_$]/.test(before)) {
        i += 1;
        continue;
      }
      let j = i + 3;
      while (j < src.length && /\s/.test(src[j]!)) j += 1;
      if (src[j] !== "`") {
        i += 3;
        continue;
      }
      const start = i;
      let k = j + 1;
      let raw = "";
      while (k < src.length) {
        const c = src[k]!;
        if (c === "\\") {
          raw += c + (src[k + 1] ?? "");
          k += 2;
          continue;
        }
        if (c === "`") {
          k += 1;
          break;
        }
        if (c === "$" && src[k + 1] === "{") {
          raw += "${";
          let depth = 1;
          k += 2;
          let inner = "";
          while (k < src.length && depth > 0) {
            const cc = src[k]!;
            const nn = src[k + 1];
            if (cc === "\\") {
              inner += cc + (src[k + 1] ?? "");
              k += 2;
              continue;
            }
            if (cc === '"' || cc === "'" || cc === "`") {
              const q = cc;
              inner += cc;
              k += 1;
              while (k < src.length) {
                const cq = src[k]!;
                if (cq === "\\") {
                  inner += cq + (src[k + 1] ?? "");
                  k += 2;
                  continue;
                }
                inner += cq;
                k += 1;
                if (cq === q) break;
              }
              continue;
            }
            if (cc === "{") depth += 1;
            else if (cc === "}") {
              depth -= 1;
              if (depth === 0) {
                k += 1;
                break;
              }
            }
            inner += cc;
            k += 1;
          }
          raw += `${inner}}`;
          continue;
        }
        raw += c;
        k += 1;
      }
      out.push({ text: raw, start });
      i = k;
      continue;
    }
    if (ch === "`") {
      // Skip non-sql template literals so `sql` inside their text is ignored.
      let k = i + 1;
      while (k < src.length) {
        if (src[k] === "\\") {
          k += 2;
          continue;
        }
        if (src[k] === "`") {
          k += 1;
          break;
        }
        if (src[k] === "$" && src[k + 1] === "{") {
          let depth = 1;
          k += 2;
          while (k < src.length && depth > 0) {
            const cc = src[k]!;
            if (cc === "{") depth += 1;
            else if (cc === "}") depth -= 1;
            k += 1;
          }
          continue;
        }
        k += 1;
      }
      i = k;
      continue;
    }
    i += 1;
  }
  return out;
}

function decodeSqlTemplate(raw: string, issueLocals: Set<string>): string {
  let out = "";
  let i = 0;
  while (i < raw.length) {
    if (raw[i] === "\\") {
      out += raw[i + 1] ?? "";
      i += 2;
      continue;
    }
    if (raw[i] === "$" && raw[i + 1] === "{") {
      let depth = 1;
      let j = i + 2;
      while (j < raw.length && depth > 0) {
        if (raw[j] === "{") depth += 1;
        else if (raw[j] === "}") depth -= 1;
        j += 1;
      }
      const expr = raw.slice(i + 2, j - 1).trim();
      const simple = expr.match(/^([A-Za-z_$][\w$]*)(?:\s*\.\s*([A-Za-z_$][\w$]*))?$/);
      if (simple && issueLocals.has(simple[1]!)) {
        out += simple[2] ? `${simple[1]}.${simple[2]}` : simple[1];
      } else {
        out += " __param__ ";
      }
      i = j;
      continue;
    }
    out += raw[i];
    i += 1;
  }
  return out;
}


function statementSemicolon(src: string, from: number): number {
  let depth = 0;
  let inLine = false;
  let inBlock = false;
  let quote: string | null = null;
  for (let i = from; i < src.length; i += 1) {
    const ch = src[i]!;
    const next = src[i + 1];
    if (inLine) {
      if (ch === "\n") inLine = false;
      continue;
    }
    if (inBlock) {
      if (ch === "*" && next === "/") {
        inBlock = false;
        i += 1;
      }
      continue;
    }
    if (quote) {
      if (ch === "\\") {
        i += 1;
        continue;
      }
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === "/" && next === "/") {
      inLine = true;
      i += 1;
      continue;
    }
    if (ch === "/" && next === "*") {
      inBlock = true;
      i += 1;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      quote = ch;
      continue;
    }
    if (ch === "(" || ch === "[" || ch === "{") depth += 1;
    else if (ch === ")" || ch === "]" || ch === "}") depth -= 1;
    else if (ch === ";" && depth === 0) return i;
  }
  return -1;
}

function findIssueOrderViolations(): IssueOrderViolation[] {
  const violations: IssueOrderViolation[] = [];
  for (const file of walkSourceFiles(SERVER_SRC)) {
    const src = readFileSync(file, "utf8");
    const parsed = parseSync(file, src) as { program: any };
    if (!parsed?.program) continue;
    const relativeFile = path.relative(REPO_ROOT, file).split(path.sep).join("/");
    const issueLocals = issueLocalsFor(parsed.program);
    const lines = src.split("\n");
    const lineAtOffset = (offset: number) => src.slice(0, offset).split("\n").length;

    const defs = new Map<string, string>();
    const queryVars: Array<{ name: string; start: number; where: string | null; orderBy: string | null; limit: string | null; from: string }> = [];
    const functionRanges: Array<{ start: number; end: number }> = [];
    const txRanges: Array<{ start: number; end: number }> = [];

    walkAst(parsed.program, (node) => {
      if ((node.type === "FunctionDeclaration" || node.type === "FunctionExpression" || node.type === "ArrowFunctionExpression")
        && typeof node.start === "number" && typeof node.end === "number") {
        functionRanges.push({ start: node.start, end: node.end });
      }
      if (node.type === "FunctionDeclaration" && node.id?.name) {
        defs.set(node.id.name, src.slice(node.start, node.end));
      }
      if (node.type === "VariableDeclarator" && node.id?.type === "Identifier") {
        if (node.init) {
          const text = src.slice(node.init.start, node.init.end);
          defs.set(node.id.name, text);
          if (node.init.type === "CallExpression") {
            const info = issueQueryInfo(node.init, src, issueLocals);
            if (info && "from" in info && info.from) {
              queryVars.push({ name: node.id.name, start: node.start, where: info.where ?? null, orderBy: info.orderBy ?? null, limit: info.limit ?? null, from: info.from });
            }
          }
        }
      }
    });

    const txRe = /\.transaction\s*\(/g;
    let txMatch: RegExpExecArray | null;
    while ((txMatch = txRe.exec(src))) {
      const open = src.indexOf("(", txMatch.index + ".transaction".length);
      const close = scanBalanced(src, open);
      if (close > 0) txRanges.push({ start: open, end: close });
    }

    const scopeKeys = (offset: number): string[] => {
      const keys: string[] = [];
      for (const range of [...txRanges.filter((r) => r.start <= offset && offset <= r.end)
        .sort((a, b) => (a.end - a.start) - (b.end - b.start))]) {
        keys.push(`tx:${range.start}:${range.end}`);
      }
      const innermostFn = functionRanges.filter((r) => r.start <= offset && offset <= r.end)
        .sort((a, b) => (a.end - a.start) - (b.end - b.start))[0];
      if (innermostFn) keys.push(`fn:${innermostFn.start}:${innermostFn.end}`);
      if (keys.length === 0) keys.push("root");
      return keys;
    };

    type Event = {
      offset: number;
      kind: "lock" | "update" | "raw";
      multi: boolean;
      ordered: boolean;
      line: number;
      detail: string;
    };
    const events: Event[] = [];
    const issueLockCalls: Array<{ start: number; end: number; where: string; single: boolean }> = [];

    walkAst(parsed.program, (node) => {
      if (node.type !== "CallExpression") return;
      const prop = oxcPropName(node.callee);
      if (prop === "for") {
        const arg0 = node.arguments?.[0];
        const mode = arg0?.type === "Literal" ? String(arg0.value) : "";
        if (!LOCK_MODES.test(mode)) return;
        let info = issueQueryInfo(node, src, issueLocals);
        if (!info) {
          const object = node.callee?.object;
          if (object?.type === "Identifier") {
            const candidates = queryVars.filter((q) => q.name === object.name && q.start < node.start)
              .sort((a, b) => b.start - a.start);
            if (candidates[0]) info = { from: candidates[0].from, where: candidates[0].where, orderBy: candidates[0].orderBy, limit: candidates[0].limit };
          }
        }
        if (!info || !("from" in info) || !info.from) return;
        const limitOne = info.limit?.trim() === "1";
        const single = limitOne || isSingleIssuePredicate(info.where ?? null, issueLocals, defs);
        const ordered = ordersByIssueId(info.orderBy ?? null, issueLocals);
        issueLockCalls.push({ start: node.start, end: node.end, where: info.where ?? "", single });
        events.push({
          offset: node.start,
          kind: "lock",
          multi: !single,
          ordered,
          line: lineAtOffset(node.start),
          detail: `SELECT ... FOR ${mode} on issues ${single ? "(single row)" : ordered ? "(ordered by issues.id)" : `missing ORDER BY issues.id (where: ${(info.where ?? "").replace(/\s+/g, " ").slice(0, 120)})`}`,
        });
        return;
      }
      if (prop === "update" || prop === "delete") {
        const first = node.arguments?.[0];
        if (!first || first.type !== "Identifier" || !issueLocals.has(src.slice(first.start, first.end))) return;
        const semi = statementSemicolon(src, node.end);
        const sliceEnd = semi > 0 ? semi : Math.min(src.length, node.end + 2500);
        const chainText = src.slice(node.start, sliceEnd);
        const whereRel = chainText.indexOf(".where(");
        let whereText: string | null = null;
        if (whereRel >= 0) {
          const open = node.start + whereRel + ".where".length;
          const close = scanBalanced(src, open);
          if (close > 0) whereText = src.slice(open + 1, close);
        }
        const single = isSingleIssuePredicate(whereText, issueLocals, defs);
        events.push({
          offset: node.start,
          kind: "update",
          multi: !single,
          ordered: false,
          line: lineAtOffset(node.start),
          detail: `${prop}(issues) ${single ? "(single row)" : "set mutation without a prior ordered issue lock"}`,
        });
      }
    });

    for (const template of extractSqlTemplates(src)) {
      const decoded = decodeSqlTemplate(template.text, issueLocals);
      if (!/\bissues\b/i.test(decoded)) continue;
      const mentionsIssuesTable = /\b(?:from|join|update|delete\s+from)\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?issues\b/i.test(decoded);
      if (!mentionsIssuesTable) continue;
      const lockMatch = /\bfor\s+(no\s+key\s+update|key\s+share|update|share)\b/i.exec(decoded);
      const isUpdate = /\bupdate\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?issues\b/i.test(decoded);
      const isDelete = /\bdelete\s+from\s+(?:only\s+)?(?:(?:"?[a-z_][\w]*"?)\.)?issues\b/i.test(decoded);
      const hasIdIn = /\bid\s+in\s*\(/i.test(decoded);
      const hasParamEq = /(?:^|[^\w$])(?:[a-z_][\w]*\.)?id\s*=\s*(?:__param__|\$\{)/i.test(decoded);
      const singleRow = hasParamEq && !hasIdIn;
      const mutationIndex = decoded.search(/\b(?:update|delete)\b/i);
      const mutationTail = mutationIndex >= 0 ? decoded.slice(mutationIndex) : decoded;
      const singleRowMutation = hasParamEq
        && !hasIdIn
        && /(?:^|[^\w$])(?:[a-z_][\w]*\.)?id\s*=\s*(?:__param__|\$\{)/i.test(mutationTail)
        && !/\bupdate\b[\s\S]*\bupdate\b/i.test(mutationTail);
      const limitOne = /\blimit\s+1\b/i.test(decoded);
      const orderById = /\border\s+by\s+(?:[a-z_][\w]*\.)?id\b/i.test(decoded)
        && !/\border\s+by\s+(?:[a-z_][\w]*\.)?id\s+desc\b/i.test(decoded);
      const hasOrderedLockInStatement = orderById && Boolean(lockMatch);
      const line = lineAtOffset(template.start);

      if (lockMatch && !isUpdate && !isDelete) {
        if (singleRow || limitOne) continue;
        events.push({
          offset: template.start,
          kind: "raw",
          multi: true,
          ordered: orderById,
          line,
          detail: `raw SELECT ... FOR ${lockMatch[1]} on issues ${orderById ? "(ordered by id)" : "missing ORDER BY id"}`,
        });
      }
      if (isUpdate || isDelete) {
        events.push({
          offset: template.start,
          kind: "raw",
          multi: !singleRowMutation,
          ordered: hasOrderedLockInStatement,
          line,
          detail: `raw ${isUpdate ? "UPDATE" : "DELETE"} issues ${singleRowMutation ? "(single row)" : hasOrderedLockInStatement ? "(ordered lock in statement)" : "without ordered issue lock"}`,
        });
      }
    }

    events.sort((a, b) => a.offset - b.offset);
    const orderedLockOffsetsByScope = new Map<string, number[]>();
    const hasPriorOrderedLock = (offset: number): boolean => scopeKeys(offset).some((key) =>
      (orderedLockOffsetsByScope.get(key) ?? []).some((lockOffset) => lockOffset < offset));
    const recordOrderedLock = (offset: number) => {
      for (const key of scopeKeys(offset)) {
        const list = orderedLockOffsetsByScope.get(key) ?? [];
        list.push(offset);
        orderedLockOffsetsByScope.set(key, list);
      }
    };

    for (const event of events) {
      if (event.kind === "lock" || (event.kind === "raw" && event.ordered)) {
        if (event.ordered && event.multi) {
          recordOrderedLock(event.offset);
          continue;
        }
        if (!event.multi) continue;
        if (event.kind === "raw" && event.ordered) continue;
        if (!event.ordered) {
          violations.push({
            kind: "set-lock",
            file: relativeFile,
            line: event.line,
            detail: event.detail,
            key: `${relativeFile}|set-lock|${event.line}`,
          });
        }
        continue;
      }
      // Drizzle/raw set updates and deletes.
      if (!event.multi) continue;
      if (event.kind === "raw" && event.ordered) continue;
      if (event.kind === "raw" && event.detail.includes("ordered lock in statement")) continue;
      if (!hasPriorOrderedLock(event.offset)) {
        violations.push({
          kind: event.kind === "raw" ? "raw-sql" : "set-update",
          file: relativeFile,
          line: event.line,
          detail: event.detail,
          key: `${relativeFile}|${event.kind === "raw" ? "raw-sql" : "set-update"}|${event.line}`,
        });
      }
    }

    // Loops that lock a different issue per iteration must sort ids first.
    walkAst(parsed.program, (node) => {
      if (node.type !== "ForOfStatement") return;
      const leftName = node.left?.type === "VariableDeclaration"
        ? node.left.declarations?.[0]?.id?.name
        : node.left?.type === "Identifier" ? node.left.name : null;
      if (!leftName || !node.right || !node.body) return;
      const bodyText = src.slice(node.body.start, node.body.end);
      if (bodyText.includes(".transaction")) return;
      if (!new RegExp(`\\b${leftName}\\b`).test(bodyText)) return;
      const hasAssertLock = /assertAgentInteraction\(/.test(bodyText) && /lock\s*:\s*true/.test(bodyText);
      const hasDirectLock = issueLockCalls.some((call) =>
        call.start >= node.body.start && call.end <= node.body.end
        && new RegExp(`\\b${leftName}\\b`).test(call.where));
      if (!hasAssertLock && !hasDirectLock) return;
      const iterable = src.slice(node.right.start, node.right.end);
      if (/\.sort\s*\(/.test(iterable)) return;
      const line = lineAtOffset(node.start);
      violations.push({
        kind: "loop",
        file: relativeFile,
        line,
        detail: `loop locks issues one by one without sorting ids first (iterable: ${iterable.replace(/\s+/g, " ").slice(0, 120)})`,
        key: `${relativeFile}|loop|${line}`,
      });
    });
  }
  return violations.sort((a, b) => a.file.localeCompare(b.file) || a.line - b.line || a.kind.localeCompare(b.kind));
}

function formatIssueOrderViolations(violations: readonly IssueOrderViolation[]): string {
  return violations.map((v) => `${v.kind} ${v.file}:${v.line} ${v.detail}`).join("\n");
}

describe("global multi-table row-lock order", () => {
  const violations = findViolations();

  it("locks issues -> native_run_finalizations -> heartbeat_runs, allowing only known shrinking exceptions", () => {
    console.log(`[row-lock-order] ${violations.length} violation(s)\n${formatViolationList(violations)}`);
    const unexpected = violations.filter((violation) => !KNOWN_VIOLATIONS.has(violation.key));
    expect(
      unexpected,
      `Row-lock violations outside the shrinking allow-list (${unexpected.length}):\n${formatViolationList(unexpected)}`,
    ).toEqual([]);
  });

  it("keeps the known-violation allow-list free of stale entries", () => {
    const currentKeys = new Set(violations.map((violation) => violation.key));
    const stale = [...KNOWN_VIOLATIONS].filter((key) => !currentKeys.has(key));
    expect(stale, `Fixed paths must be removed from KNOWN_VIOLATIONS:\n${stale.join("\n")}`).toEqual([]);
  });
});

describe("issue-row lock order (ascending issues.id)", () => {
  const violations = findIssueOrderViolations();

  it("locks every multi-issue set or loop in ascending issues.id order, allowing only known shrinking exceptions", () => {
    console.log(`[issue-row-order] ${violations.length} violation(s)\n${formatIssueOrderViolations(violations)}`);
    const unexpected = violations.filter((v) => !KNOWN_ISSUE_ORDER_VIOLATIONS.has(v.key));
    expect(
      unexpected,
      `Issue-row lock-order violations outside the shrinking allow-list (${unexpected.length}):\n${formatIssueOrderViolations(unexpected)}`,
    ).toEqual([]);
  });

  it("keeps the issue-row-order allow-list free of stale entries", () => {
    const currentKeys = new Set(violations.map((v) => v.key));
    const stale = [...KNOWN_ISSUE_ORDER_VIOLATIONS].filter((key) => !currentKeys.has(key));
    expect(stale, `Fixed issue-row order paths must be removed from KNOWN_ISSUE_ORDER_VIOLATIONS:\n${stale.join("\n")}`).toEqual([]);
  });
});
