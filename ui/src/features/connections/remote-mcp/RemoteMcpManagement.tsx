import { useState } from "react";
import { Button } from "@/components/ui/button";
import { AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger } from "@/components/ui/alert-dialog";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { connectAgainNotice, keyStillWorksNotice } from "../googleAccessRemoval";

/** Shared by the saved connection and its interactive review stories. */
export function RemoteMcpManagement({ providerName, ownAppName = providerName, needsNoKey = false, leavesKey = !needsNoKey, connected = true, canReconnect = true, canDisconnect = true, busy = false, onReconnect, onManage, onDisconnect }: {
  providerName: string;
  /** The app's name without an owner or a connection label: where its key is changed. */
  ownAppName?: string;
  /** Connected without a sign-in or a key. */
  needsNoKey?: boolean;
  /** Its key or sign-in can go on working at the app. */
  leavesKey?: boolean;
  connected?: boolean;
  canReconnect?: boolean;
  canDisconnect?: boolean;
  busy?: boolean;
  onReconnect: () => void;
  onManage: () => void;
  onDisconnect: () => void | Promise<unknown>;
}) {
  const [confirming, setConfirming] = useState(false);
  return <section className="space-y-4">
    <h2 className="text-sm font-semibold">Connection settings</h2>
    <div className="flex flex-wrap items-center gap-3">
      <Button variant="outline" disabled={!canReconnect || busy} onClick={onReconnect}>Reconnect</Button>
      <Button variant="outline" onClick={onManage}>Manage in {providerName}</Button>
      {connected && canDisconnect && <AlertDialog open={confirming} onOpenChange={(open) => { if (!busy) setConfirming(open); }}>
        <AlertDialogTrigger asChild><Button variant="ghost" className="text-destructive">Disconnect</Button></AlertDialogTrigger>
        <AlertDialogContent className={ANALYTICS_MASK_CLASS}>
          <AlertDialogHeader>
            <AlertDialogTitle>Disconnect {providerName}?</AlertDialogTitle>
            <AlertDialogDescription>Agents lose access immediately. {leavesKey ? `${keyStillWorksNotice(ownAppName)} ` : null}Other connections are unaffected. Actions already sent to the provider may still complete. {connectAgainNotice(needsNoKey)}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={busy}>Cancel</AlertDialogCancel>
            <AlertDialogAction disabled={busy} onClick={async (event) => {
              event.preventDefault();
              try { await onDisconnect(); setConfirming(false); } catch { /* The controller displays the failure. */ }
            }}>{busy ? "Disconnecting…" : "Disconnect connection"}</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>}
    </div>
  </section>;
}
