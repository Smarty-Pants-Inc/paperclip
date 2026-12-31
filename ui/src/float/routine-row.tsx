import type { ReactNode } from "react";
import { Hand, Repeat, Zap } from "lucide-react";
import { Kind, Row } from "./parts";
import type { StartedBy } from "./routine-starts";
import "./routines.css";

export type RowState = { text: string; tone: "quiet" | "waiting" | "problem" };

/** The switch of a routine: a 44 px target around the track. */
export function OnOff({ on, label, disabled, onFlip }: { on: boolean; label: string; disabled?: boolean; onFlip: () => void }) {
  return (
    <button type="button" role="switch" className="fl-onoff" aria-checked={on} aria-label={label} disabled={disabled} onClick={onFlip}>
      <i />
    </button>
  );
}

const ICONS = { time: Repeat, event: Zap, both: Repeat, neither: Hand } as const;

/**
 * One line of the list of routines. It takes plain fields, so a line needs no routine behind it. A press opens `to`; with
 * something to unfold (`children`) it opens in place instead, and the list says which line is open.
 */
export function RoutineRow({
  title, agent, starts, startsWords, state, lastRun, off, toggle, to, menu, open, onOpenChange, children,
}: {
  title: string;
  agent?: string;
  starts: StartedBy;
  startsWords: string;
  state?: RowState;
  lastRun?: string;
  /** Dims the line. */
  off?: boolean;
  toggle?: { on: boolean; disabled?: boolean; onFlip: () => void };
  to?: string;
  menu?: ReactNode;
  open?: boolean;
  onOpenChange?: (open: boolean) => void;
  children?: ReactNode;
}) {
  const Icon = ICONS[starts];
  return (
    <div className="fl-routine" data-off={off || undefined}>
      <Row
        icon={<Kind><Icon size={18} aria-hidden /></Kind>}
        title={title}
        note={agent ? `${startsWords} · ${agent}` : startsWords}
        end={state || lastRun ? (
          <>
            {state ? <span className="fl-state" data-tone={state.tone}>{state.text}</span> : null}
            {lastRun ? <time>{lastRun}</time> : null}
          </>
        ) : undefined}
        aside={toggle || menu ? (
          <>
            {toggle ? <OnOff on={toggle.on} disabled={toggle.disabled} onFlip={toggle.onFlip} label={title} /> : null}
            {menu}
          </>
        ) : undefined}
        to={children ? undefined : to}
        open={open}
        onOpenChange={onOpenChange}
      >
        {children}
      </Row>
    </div>
  );
}
