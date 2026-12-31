/**
 * The server's clock, as far as this page can know it.
 *
 * This computer's clock can be wrong by seconds or hours, so it can't tell when
 * a deadline that the server set has passed. But every answer says when it was
 * made, and no answer arrives before that. So the time in it, carried on by the
 * page's stopwatch, is the server's time or a little less. The latest one wins:
 * an old answer out of a cache changes nothing.
 */
let serverTimeAtPageStart = Number.NEGATIVE_INFINITY;

/** Note a time that the server wrote into an answer which has arrived. */
export function noteServerTime(writtenAt: string | null | undefined): void {
  const time = Date.parse(writtenAt ?? "");
  if (Number.isFinite(time)) serverTimeAtPageStart = Math.max(serverTimeAtPageStart, time - performance.now());
}

/**
 * The server's time now, or up to about a second less. The stopwatch may stand
 * still while the computer sleeps; the first answer after that puts it right.
 */
export function serverNow(): number {
  return Number.isFinite(serverTimeAtPageStart) ? serverTimeAtPageStart + performance.now() : Date.now();
}
