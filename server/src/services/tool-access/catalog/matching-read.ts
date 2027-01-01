import { isDeepStrictEqual } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { connectionGrants, toolConnections } from "@paperclipai/db";
import { conflict, HttpError } from "../../../errors.js";
import type { ActorInfo } from "../types.js";
import type { ConnectionCredentialAccess } from "../credential-access.js";
import type { ConnectionRef } from "./contracts.js";
import type { ToolCatalogDiscovery } from "./discovery.js";

type Connection = typeof toolConnections.$inferSelect;
type Grant = typeof connectionGrants.$inferSelect;
type Selection = { grant: Grant | null } | { refusal: unknown };

/**
 * An edit changed the connection or its grant after a check read them. Never
 * an answer: `withMatchingRead` starts the check again on what is stored now.
 */
export class ConnectionEditedDuringCheck extends Error {
  constructor() {
    super("The connection was edited while it was being checked");
  }
}

/** Far more edits than can overtake one check. Past it, the check itself must be writing something it compares. */
const MOST_STARTS = 20;

function asRecord(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/**
 * A connection's settings without what a check or a token refresh records in
 * them while it runs: the negotiated protocol, Railway's API status, and a
 * sign-in's expiry, scope and refresh lease.
 */
function settings(config: unknown) {
  const {
    oauth, providerMetadata: _metadata, mcpProtocolVersion: _version, mcpSessionRequired: _session,
    railwayApiStatus: _status, railwayApiMessage: _message, ...rest
  } = asRecord(config);
  const { provider, tokenUrl, clientId, resource, strategy } = asRecord(oauth);
  return { ...rest, oauth: { provider, tokenUrl, clientId, resource, strategy } };
}

const byPath = <T>(refs: T[] | null | undefined, path: (ref: T) => string) =>
  [...(refs ?? [])].sort((left, right) => path(left).localeCompare(path(right)));

/** Everything on the connection row that decides where a check's request goes and what it carries. */
function connectionState(connection: Connection) {
  return structuredClone([
    connection.transport, connection.authKind, connection.credentialPolicy, connection.credentialSource, connection.externalCredential,
    byPath(connection.credentialRefs, (ref) => ref.name), byPath(connection.credentialSecretRefs, (ref) => ref.configPath),
    settings(connection.config), settings(connection.transportConfig),
  ]);
}

const grantState = (grant: Grant | null) => grant && structuredClone([grant.id, byPath(grant.credentialSecretRefs, (ref) => ref.configPath)]);

const selectionState = (selection: Selection) => "grant" in selection
  ? grantState(selection.grant)
  : ["refused", selection.refusal instanceof HttpError ? asRecord(selection.refusal.details).code : null];

/** One connection and the grants that belong with it, read together for one check. */
export type MatchingRead = {
  connection: Connection;
  /** The active default organization grant. */
  sharedGrant: Grant | null;
  /** The grant this caller's credential comes from; throws the selection's refusal. */
  vaultGrant(actor?: ActorInfo): Grant | null;
  /** Takes the grant a token refresh returned, unless an edit changed its refs. */
  useRefreshedGrant(grant: Grant): void;
  /** Refuses a connection row a token refresh read again, if an edit changed it. */
  assertSameConnection(connection: Connection): void;
  /** Resolves credentials, and gives them out only if the read is still what is stored. */
  whileCurrent<T>(resolve: () => Promise<T>): Promise<T>;
};

type Reads = {
  getConnectionRow(idOrUid: string, companyId: string): Promise<Connection>;
  readVaultGrant(connection: Connection, actor?: ActorInfo): Promise<Grant | null>;
  readSharedGrant(connection: Connection): Promise<Grant | null>;
};

/** The credential readers and discovery that use one matching read and no other grant. */
export type MatchingReaders = { credentials: ConnectionCredentialAccess; discovery: ToolCatalogDiscovery };

export function createMatchingReads(db: Db, { getConnectionRow, readVaultGrant, readSharedGrant }: Reads, bind: (read: MatchingRead) => MatchingReaders) {
  /**
   * Which write each of these rows comes from: another value after every
   * committed write of the connection or of one of its grants. One statement,
   * so the rows are from one moment.
   */
  async function lastWrites(ref: ConnectionRef) {
    const [rows] = await db.select({
      lastWrites: sql<string>`md5(concat_ws(',', min(${toolConnections}.xmin::text), string_agg(${connectionGrants.id}::text || ':' || ${connectionGrants}.xmin::text, ',' order by ${connectionGrants.id})))`,
    }).from(toolConnections)
      .leftJoin(connectionGrants, and(eq(connectionGrants.companyId, toolConnections.companyId), eq(connectionGrants.connectionId, toolConnections.id)))
      .where(and(eq(toolConnections.id, ref.id), eq(toolConnections.companyId, ref.companyId)));
    return rows!.lastWrites;
  }

  async function readRows(ref: ConnectionRef, actor: ActorInfo | undefined) {
    const connection = await getConnectionRow(ref.id, ref.companyId);
    const select = async (caller: ActorInfo | undefined): Promise<Selection> => {
      try {
        return { grant: await readVaultGrant(connection, caller) };
      } catch (refusal) {
        if (refusal instanceof HttpError) return { refusal };
        throw refusal;
      }
    };
    return {
      connection, sharedGrant: await readSharedGrant(connection),
      forCaller: await select(actor), forNoCaller: await select(undefined),
    };
  }

  // An edit writes the connection and its grant in one transaction. With no
  // write between the two looks at their last writes, what is read in between
  // is from one moment: both from before an edit or both from after it. Any
  // write reads them again. No transaction is held for it, so the first one of
  // a catalog refresh stays the one that publishes.
  async function readTogether(ref: ConnectionRef, actor: ActorInfo | undefined) {
    let before = await lastWrites(ref);
    for (let looks = 0; looks < MOST_STARTS; looks += 1) {
      const stored = await readRows(ref, actor);
      const after = await lastWrites(ref);
      if (after === before) return stored;
      before = after;
    }
    throw new ConnectionEditedDuringCheck();
  }

  const stateOf = (stored: Awaited<ReturnType<typeof readTogether>>) => [
    connectionState(stored.connection), grantState(stored.sharedGrant), selectionState(stored.forCaller), selectionState(stored.forNoCaller),
  ];

  async function open(ref: ConnectionRef, actor: ActorInfo | undefined): Promise<MatchingRead> {
    const stored = await readTogether(ref, actor);
    // Taken now: a check saves the protocol it negotiated on its own copy of the row.
    const state = stateOf(stored);
    const assertCurrent = async () => {
      if (!isDeepStrictEqual(stateOf(await readTogether(ref, actor)), state)) throw new ConnectionEditedDuringCheck();
    };
    return {
      connection: stored.connection,
      sharedGrant: stored.sharedGrant,
      vaultGrant(caller) {
        const selection = caller ? stored.forCaller : stored.forNoCaller;
        if ("refusal" in selection) throw selection.refusal;
        return selection.grant;
      },
      useRefreshedGrant(grant) {
        for (const selection of [stored.forCaller, stored.forNoCaller]) {
          if (!("grant" in selection) || selection.grant?.id !== grant.id) continue;
          if (!isDeepStrictEqual(grantState(grant), grantState(selection.grant))) throw new ConnectionEditedDuringCheck();
          selection.grant = grant;
        }
      },
      assertSameConnection(connection) {
        if (!isDeepStrictEqual(connectionState(connection), state[0])) throw new ConnectionEditedDuringCheck();
      },
      async whileCurrent(resolve) {
        let resolved: Awaited<ReturnType<typeof resolve>>;
        try {
          resolved = await resolve();
        } catch (error) {
          // The sign-in service refused this read's own token, and the refresh
          // recorded that on the rows: its answer, not an edit.
          if (error instanceof HttpError && asRecord(error.details).code === "oauth_reauthorization_required") throw error;
          await assertCurrent();
          throw error;
        }
        await assertCurrent();
        return resolved;
      },
    };
  }

  /**
   * Runs a check on a connection and grant read together, and starts it again
   * when an edit commits before the check has used what it read. What was
   * resolved across that edit is dropped, never given to a server, however
   * often that happens. A connection that changes every time is answered with a
   * conflict, and nothing is stored about it.
   */
  return async function withMatchingRead<T>(ref: ConnectionRef, actor: ActorInfo | undefined, check: (connection: Connection, readers: MatchingReaders) => Promise<T>): Promise<T> {
    for (let starts = 0; starts < MOST_STARTS; starts += 1) {
      try {
        const read = await open(ref, actor);
        return await check(read.connection, bind(read));
      } catch (error) {
        if (!(error instanceof ConnectionEditedDuringCheck)) throw error;
      }
    }
    throw conflict("This connection kept changing while it was being checked. Try again.", { code: "connection_credentials_changed", connectionId: ref.id });
  };
}

export type WithMatchingRead = ReturnType<typeof createMatchingReads>;
