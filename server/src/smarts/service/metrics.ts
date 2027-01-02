// Counters for the page's "What to measure": database writes per active minute
// and per idle room, persist time, pushes, duplicates. Served only on the
// loopback admin port, never through the public door.

type MinuteBucket = { minute: string; transactions: number; updateRows: number; snapshots: number; otherWrites: number; pushes: number };

function minuteKey(now = new Date()) {
  return now.toISOString().slice(0, 16);
}

class Metrics {
  startedAt = new Date().toISOString();
  dbReads = 0;
  commitTransactions = 0;
  updateRowsWritten = 0;
  duplicateUpdates = 0;
  noEffectUpdates = 0;
  snapshotsWritten = 0;
  otherWrites = 0;
  commitFailures = 0;
  pushesReceived = 0;
  acksSent = 0;
  broadcastsSent = 0;
  awarenessRelayed = 0;
  connectionsOpened = 0;
  doorRefusals = 0;
  // Packets and memory (packets.ts, memory.ts).
  packetsSent = 0;
  messagesPacked = 0;
  receiversFellBehind = 0;
  editsReadBack = 0;
  opened = 0;
  basesRead = 0;
  folded = 0;
  woken = 0;
  noRoom = 0;
  tooLarge = 0;
  threadDeaths = 0;
  /** How often somebody met a limit of their share (share.ts). */
  readonly limits = { windows: 0, opens: 0, read: 0, saved: 0, large: 0, cursors: 0, parts: 0 };
  frontCollections = 0;
  frontCollectionMs = 0;
  openMs: number[] = [];
  persistMs: number[] = [];
  minutes = new Map<string, MinuteBucket>();

  private bucket() {
    const key = minuteKey();
    let b = this.minutes.get(key);
    if (!b) {
      b = { minute: key, transactions: 0, updateRows: 0, snapshots: 0, otherWrites: 0, pushes: 0 };
      this.minutes.set(key, b);
      // keep two hours
      if (this.minutes.size > 120) this.minutes.delete(this.minutes.keys().next().value as string);
    }
    return b;
  }

  recordCommit(rowsAttempted: number, rowsWritten: number, ms: number) {
    this.commitTransactions += 1;
    this.updateRowsWritten += rowsWritten;
    this.duplicateUpdates += rowsAttempted - rowsWritten;
    this.persistMs.push(ms);
    if (this.persistMs.length > 5000) this.persistMs.shift();
    const b = this.bucket();
    b.transactions += 1;
    b.updateRows += rowsWritten;
  }

  recordSnapshot() {
    this.snapshotsWritten += 1;
    this.bucket().snapshots += 1;
  }

  recordOtherWrite() {
    this.otherWrites += 1;
    this.bucket().otherWrites += 1;
  }

  recordPush() {
    this.pushesReceived += 1;
    this.bucket().pushes += 1;
  }

  recordOpen(ms: number) {
    this.opened += 1;
    this.openMs.push(ms);
    if (this.openMs.length > 1000) this.openMs.shift();
  }

  snapshot() {
    const sorted = [...this.persistMs].sort((a, b) => a - b);
    const q = (p: number) => (sorted.length ? Number(sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))].toFixed(2)) : null);
    return {
      startedAt: this.startedAt,
      dbReads: this.dbReads,
      commitTransactions: this.commitTransactions,
      updateRowsWritten: this.updateRowsWritten,
      duplicateUpdates: this.duplicateUpdates,
      noEffectUpdates: this.noEffectUpdates,
      snapshotsWritten: this.snapshotsWritten,
      otherWrites: this.otherWrites,
      commitFailures: this.commitFailures,
      pushesReceived: this.pushesReceived,
      acksSent: this.acksSent,
      broadcastsSent: this.broadcastsSent,
      awarenessRelayed: this.awarenessRelayed,
      connectionsOpened: this.connectionsOpened,
      doorRefusals: this.doorRefusals,
      packetsSent: this.packetsSent,
      messagesPacked: this.messagesPacked,
      receiversFellBehind: this.receiversFellBehind,
      editsReadBack: this.editsReadBack,
      basesRead: this.basesRead,
      limits: this.limits,
      frontCollections: this.frontCollections,
      slowestFrontCollectionMs: Math.round(this.frontCollectionMs),
      documents: { opened: this.opened, folded: this.folded, woken: this.woken, noRoom: this.noRoom, tooLarge: this.tooLarge, threadDeaths: this.threadDeaths, slowestOpenMs: Math.round(Math.max(0, ...this.openMs)) },
      persistMs: { n: sorted.length, p50: q(0.5), p95: q(0.95), max: sorted.at(-1) ?? null },
      minutes: [...this.minutes.values()],
    };
  }
}

export const metrics = new Metrics();
