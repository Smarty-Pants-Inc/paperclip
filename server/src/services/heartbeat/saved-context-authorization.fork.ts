import { selectConnectorSource, type ConnectorCarry } from "../connector-continuity.fork.js";
import { parseObject } from "../../adapters/utils.js";

/**
 * Fork: the authorizations a kept Pi session needs when its saved native context differs from this run's, taken for the run the
 * native layer selected as the session's source: verified against that run, never the task session row's last run (a session id names a
 * conversation, not a run, and a failed run can follow the selected source and write the row).
 */
type Authorizations = {
  connectionNoticeReplayed: ReadonlyArray<{ id: string; name: string; reason: string }>;
  skillVersionsReplayed: ReadonlyArray<{ key: string; from: string; to: string }>;
};
type Session = Partial<Authorizations> & {
  connectorCarry?: ConnectorCarry;
  authorizeSavedContext?: (digests: { saved: string | null | undefined; current: string | null | undefined; savedRunId: string | null | undefined }) => Promise<Authorizations>;
};

export async function authorizationsForSelectedSource(
  session: Session,
  previousNativeRun: { id: string; runnerProfileJson: unknown } | null,
  currentDigest: string | undefined,
): Promise<Authorizations> {
  const fallback = { connectionNoticeReplayed: session.connectionNoticeReplayed ?? [], skillVersionsReplayed: session.skillVersionsReplayed ?? [] };
  if (previousNativeRun) selectConnectorSource(previousNativeRun, session.connectorCarry);
  if (!previousNativeRun || !session.authorizeSavedContext) return fallback;
  const saved = parseObject(parseObject(parseObject(previousNativeRun.runnerProfileJson).nativeExecutionInput).runtimeContext).aggregateDigest as string | undefined;
  if (saved === currentDigest) return fallback;
  return await session.authorizeSavedContext({ saved, current: currentDigest, savedRunId: previousNativeRun.id });
}
