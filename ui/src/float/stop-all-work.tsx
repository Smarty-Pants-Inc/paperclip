import { useEffect, useRef, useState } from "react";
import { OctagonX, Play } from "lucide-react";
import { CompanyEmergencyStopCard, type CompanyEmergencyStopCardProps } from "@/components/CompanyEmergencyStopCard";
import { Field, FloatButton, FloatSheet, Group } from "./parts";

const count = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

/**
 * The emergency stop as one button, with the same calls as today's card. Today's card stays behind "Details", with its
 * proofs, "Refresh proof" and the paused and archived states. It gets no button that is already outside of it.
 */
export function StopAllWork(props: CompanyEmergencyStopCardProps) {
  const { status, onEmergencyStop, onResume, onRefresh, isStopping = false, isResuming = false, error = null } = props;
  const [asking, setAsking] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  const [reason, setReason] = useState(status.stopReason ?? "");

  const stopped = status.emergencyStopped;
  const verified = stopped && status.verifiedStopped;
  const unconfirmed = status.unconfirmedLeaseCount ?? status.unconfirmedLeases.length;
  const unsure = stopped && !verified && unconfirmed > 0 && status.activeRuns === 0;
  const stopping = isStopping || (stopped && !verified && !unsure);
  const waiting = status.queuedRuns + status.scheduledRetryRuns;
  const running = [
    status.activeRuns ? count(status.activeRuns, "run") : null,
    status.activeBrowserSessions ? count(status.activeBrowserSessions, "browser session") : null,
    status.activeControllerLeases ? count(status.activeControllerLeases, "controller lease") : null,
    status.liveProviderSandboxes ? count(status.liveProviderSandboxes, "sandbox", "sandboxes") : null,
  ].filter(Boolean);
  const since = status.stoppedAt ? new Date(status.stoppedAt).toLocaleString() : null;
  const why = status.stopReason ? `Reason: ${status.stopReason}` : null;
  // While work is still breaking off, today's own "Resume company" stays reachable under Details.
  const startOutside = stopped && !stopping;

  // What still breaks off ends by itself, so the page asks again until the server has confirmed it.
  const ask = useRef(onRefresh);
  ask.current = onRefresh;
  const open = stopped && !verified;
  useEffect(() => {
    if (!open) return;
    const again = window.setInterval(() => { if (!document.hidden) ask.current?.(); }, 4_000);
    return () => window.clearInterval(again);
  }, [open]);

  return (
    <div ref={box} className="fl-set-stop" data-float-back tabIndex={-1}>
      {stopping || stopped ? (
        <Group>
          <div role="status">
            <b>
              {stopping ? "Stopping all work…" : verified ? "Every agent has stopped" : "Not everything is confirmed as stopped"}
            </b>
            {verified && !stopping ? <small>Programs they had started can still be running.</small> : null}
            {stopping && running.length > 0 ? <small>Still running: {running.join(", ")}.</small> : null}
            {unsure ? <small>{count(unconfirmed, "sandbox", "sandboxes")} {unconfirmed === 1 ? "has" : "have"} not confirmed the end. Nothing new starts.</small> : null}
            {stopped && since ? <small>Since {since}</small> : null}
            {stopped && why ? <small>{why}</small> : null}
          </div>
        </Group>
      ) : null}
      {error ? <p role="alert" className="fl-set-problem">{error}</p> : null}
      {!stopped && !status.admissionBlocked && !isStopping && onEmergencyStop ? (
        <FloatButton
          kind="danger"
          onClick={() => {
            onRefresh?.();
            setAsking(true);
          }}
        >
          <OctagonX size={16} aria-hidden /> Stop all work now
        </FloatButton>
      ) : null}
      {startOutside && onResume ? (
        <FloatButton
          kind="main"
          disabled={isResuming}
          onClick={() => {
            box.current?.focus({ preventScroll: true }); // the button goes away once work starts again
            onResume();
          }}
        >
          <Play size={16} aria-hidden /> {isResuming ? "Starting…" : "Start all work again"}
        </FloatButton>
      ) : null}
      <details>
        <summary>Details</summary>
        <CompanyEmergencyStopCard {...props} error={null} onEmergencyStop={undefined} onResume={startOutside ? undefined : onResume} />
      </details>
      <FloatSheet
        open={asking}
        onOpenChange={setAsking}
        title="Stop all work?"
        done="Stop"
        onDone={() => {
          if (!asking) return; // the second press of a double click
          setAsking(false);
          onEmergencyStop?.(reason.trim() || null);
        }}
      >
        <p className="fl-sheet-text">
          Every agent stops at once, and running work breaks off. Nothing new starts until you press Start all work again.
        </p>
        <p className="fl-sheet-text">
          Now: {status.activeRuns} running, {waiting} waiting.
        </p>
        <Group>
          <Field label="Reason">
            {/* The key that opened the window may still be down. Only the button answers it, never Return in this field. */}
            <input value={reason} onChange={(event) => setReason(event.target.value)} placeholder="Optional"
              onKeyDown={(event) => { if (event.key === "Enter") event.preventDefault(); }} />
          </Field>
        </Group>
      </FloatSheet>
    </div>
  );
}
