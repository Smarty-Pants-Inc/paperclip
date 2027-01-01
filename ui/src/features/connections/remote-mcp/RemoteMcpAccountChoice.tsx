import { Button } from "@/components/ui/button";
import { InlineBanner } from "@/components/InlineBanner";
import { ConnectionChoiceList } from "../ConnectionChoiceList";
import { StepHeader } from "../ConnectionSetupHeader";

/** Shared presentation for account reuse, including the requested external app. */
export function RemoteMcpAccountChoice({
  providerName,
  upstreamServiceName,
  connections,
  pendingId,
  error,
  onSelect,
  onCancel,
  onConnectNew,
}: {
  providerName: string;
  upstreamServiceName?: string;
  connections: { id: string; name: string }[];
  pendingId?: string | null;
  error?: string | null;
  onSelect: (id: string) => void;
  onCancel?: () => void;
  onConnectNew: () => void;
}) {
  return (
    <div className="space-y-5">
      <StepHeader
        title={upstreamServiceName ? `Connect ${upstreamServiceName} through ${providerName}` : undefined}
        appIdentity={{ name: providerName, logoUrl: null }}
        step="key" activeIndex={0} labels={[]} onCancel={onCancel} cancelDisabled={Boolean(pendingId)}
      />
      <p className="text-sm text-muted-foreground">
        Use an existing connection or connect a new account. Existing access
        stays unchanged.
      </p>
      {upstreamServiceName && (
        <InlineBanner compact>
          {providerName} is an external service that handles the connection and
          requests to {upstreamServiceName}. Reusing this account does not yet
          verify app access; the agent will check it and guide any additional
          authorization.
        </InlineBanner>
      )}
      <ConnectionChoiceList
        choices={connections.map((connection) => ({
          ...connection,
          description: "Provider account available",
        }))}
        pendingId={pendingId}
        onSelect={onSelect}
      />
      {error && (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      )}
      <div className="flex justify-end">
        <Button disabled={Boolean(pendingId)} onClick={onConnectNew}>
          Connect new
        </Button>
      </div>
    </div>
  );
}
