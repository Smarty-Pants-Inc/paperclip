import { readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseSync } from "vite";
import { expect } from "vitest";

// KEY SHARE excludes FOR UPDATE, not a plain UPDATE of these non-key columns.
// Keep the list of controller identity writers closed. A new writer must lock the
// coordinator in the same transaction before it can change the boot or generation.
type Node = { type: string; start: number; end: number; [key: string]: unknown };
const root = resolve(import.meta.dirname, "../..");
const identity = /\b(controllerBootId|controllerGeneration)\b/;

export function assertNativeEventOwnerLocks() {
  const writers = new Set<string>();
  for (const file of readdirSync(root, { recursive: true, encoding: "utf8" })) {
    if (!file.endsWith(".ts") || file.endsWith(".test.ts") || file.includes("__tests__")) continue;
    const source = readFileSync(join(root, file), "utf8");
    if (!/nativeRunFinalizations|native_run_finalizations/.test(source)) continue;
    for (const [, changes] of source.matchAll(/update\s+(?:"?native_run_finalizations"?|\$\{nativeRunFinalizations\})(?:\s+\w+)?\s+set\s+([^;`]*?)(?:\bfrom\b|\bwhere\b|[;`])/gi)) {
      expect(changes, file).not.toMatch(/\bcontroller_(?:generation|boot_id)\s*=/i);
    }
    if (!identity.test(source) || !/\.(?:update|insert)\(\s*nativeRunFinalizations\s*\)/.test(source)) continue;
    const { program, errors } = parseSync(file, source);
    expect(errors, file).toHaveLength(0);
    const text = (node: Node) => source.slice(node.start, node.end).replace(/\s+/g, "");
    const pipelinedLocks = new Map<Node, number>();
    // A spread has no key of its own. Check the columns in either arm, not
    // reads of the generation in a value such as the failure detail.
    function changesOwner(node: Node): boolean {
      switch (node.type) {
        case "ObjectExpression": return (node.properties as Node[]).some(changesOwner);
        case "SpreadElement": return changesOwner(node.argument as Node);
        case "ParenthesizedExpression": return changesOwner(node.expression as Node);
        case "ConditionalExpression": return changesOwner(node.consequent as Node) || changesOwner(node.alternate as Node);
        default: return identity.test(text((node.key ?? node) as Node));
      }
    }
    function visit(node: Node, transaction?: Node) {
      // Only the first query in an awaited batch may establish the coordinator
      // lock. A later heartbeatRuns lock must not satisfy this check.
      if (transaction && node.type === "AwaitExpression") {
        const call = node.argument as Node;
        if (call.type === "CallExpression" && text(call.callee as Node) === "Promise.all") {
          const batch = (call.arguments as Node[])[0];
          const first = batch?.type === "ArrayExpression" && (batch.elements as Node[])[0];
          if (first && /^tx\.select\(\)\.from\(nativeRunFinalizations\)\.where\(.*\)\.for\("update"\)\.limit\(1\)\.then\(/.test(text(first))) {
            pipelinedLocks.set(transaction, node.end);
          }
        }
      }
      if (node.type === "CallExpression") {
        const callee = (node.callee as Node).type === "MemberExpression" ? text(node.callee as Node) : "";
        if (callee.endsWith(".transaction")) transaction = node;
        const upsert = callee.includes(".insert(nativeRunFinalizations)") && callee.endsWith(".onConflictDoUpdate");
        if (upsert || callee.endsWith(".update(nativeRunFinalizations).set")) {
          const arg = (node.arguments as Node[])[0]!;
          const values = upsert ? (arg.properties as Node[]).find(p => text(p.key as Node) === "set")!.value as Node : arg;
          expect(values.type, file).toBe("ObjectExpression");
          if (changesOwner(values)) {
            const name = file.split(/[\\/]/).pop()!;
            writers.add(name);
            expect(transaction, file).toBeDefined();
            const before = source.slice(transaction!.start, node.start).replace(/\s+/g, "");
            if (name === "native-harness-backup-expiration.ts") {
              expect(before).toMatch(/awaitsessionRetentionBlocker\(tx,\{[^;]*checkpoint:true/);
              expect(source.replace(/\s+/g, "")).toMatch(/constfinalizationQuery=tx\.select\([^;]*\.from\(nativeRunFinalizations\)[^;]*;constfinalizations=await\(input\.checkpoint\?finalizationQuery\.for\("update"\)/);
            } else {
              const locked = /awaittx\.select\([^;]*\.(?:from|innerJoin)\(nativeRunFinalizations[,)]([^;]*)\.for\("update"(?:,\{skipLocked:true\})?\)/;
              const batchCompleted = (pipelinedLocks.get(transaction!) ?? Infinity) <= node.start;
              expect(locked.test(before) || batchCompleted, `missing coordinator FOR UPDATE in ${file}`).toBe(true);
            }
          }
        }
      }
      for (const value of Object.values(node)) {
        for (const child of Array.isArray(value) ? value : [value]) {
          if (typeof child?.type === "string") visit(child, transaction);
        }
      }
    }
    visit(program as unknown as Node);
  }
  expect([...writers].sort()).toEqual([
    "native-finalization-reconciler.ts", "native-harness-backup-expiration.ts",
    "native-restart-recovery.ts", "native-session-executor.ts",
  ]);
}
