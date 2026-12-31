import type { ReactNode } from "react";
import "./settings-pages.css";

/** "Keys": one line for each key, its value never shown. Pressing the line opens today's details. */
export function FloatKeyLine({ title, usedBy, otherUses, provided, updated, selected, onOpen, actions }: {
  title: ReactNode;
  /** Names of the agents that may use the key. */
  usedBy: string[];
  otherUses: number;
  provided: ReactNode;
  updated: ReactNode;
  selected: boolean;
  onOpen: () => void;
  actions: ReactNode;
}) {
  const used = usedBy.length > 0
    ? `Used by ${usedBy.slice(0, 2).join(", ")}${usedBy.length > 2 ? ` and ${usedBy.length - 2} more` : ""}`
    : otherUses > 0 ? `Set in ${otherUses} ${otherUses === 1 ? "place" : "places"}` : "Not used yet";
  return (
    <div className="fl-key" data-selected={selected ? "" : undefined} onClick={onOpen}>
      <div className="fl-key-main">
        {title}
        <small>
          <span title={usedBy.join(", ") || undefined}>{used}</span>
          {provided}
          {updated}
        </small>
      </div>
      <span className="fl-key-dots" aria-hidden>••••••</span>
      <div onClick={(event) => event.stopPropagation()}>{actions}</div>
    </div>
  );
}
