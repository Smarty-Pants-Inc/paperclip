/** Provenance for a range of the canonical user prompt (JS string offsets). */
export interface PromptFragment {
  kind: "static" | "user" | "metadata";
  start: number;
  end: number;
}

/** Mark renderer-owned lines before joining; unmarked bytes stay in place as metadata. */
export function collectPromptFragments(emit: (fragments: PromptFragment[]) => void) {
  const kinds = new Map<number, PromptFragment["kind"]>();
  return {
    mark(kind: PromptFragment["kind"], lines: string[], ...added: string[]) {
      for (let i = 0; i < added.length; i++) kinds.set(lines.length + i, kind);
      lines.push(...added);
    },
    publish(lines: string[], trimOffset = 0, endOffset = Infinity) {
      const fragments: PromptFragment[] = [];
      let offset = 0;
      for (const [i, line] of lines.entries()) {
        const kind = kinds.get(i) ?? "metadata";
        const start = Math.max(0, offset - trimOffset);
        offset += line.length + (i + 1 === lines.length ? 0 : 1);
        const end = Math.min(offset - trimOffset, endOffset);
        if (end <= start) continue;
        const last = fragments.at(-1);
        if (last?.kind === kind && last.end === start) last.end = end;
        else fragments.push({ kind, start, end });
      }
      emit(fragments);
    },
  };
}
