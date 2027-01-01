// The server's own way to take memory pages off a sandbox when the publisher program did not: a short shell command that
// needs nothing of that program but its folder. It keeps the program's own rules (hindsight-pages-publisher, "retire").
import { HINDSIGHT_PAGES_BASE } from "./hindsight-pages-base.js";

/** Exit codes: 0 no page is left and nobody is known to hold one open; 3 a process reads one, or may; 4 the sets are closed but kept; anything else: not done. */
export const PAGES_STILL_READ = 3;

/** As root, under the publisher's own lock:
 * - every publisher at work ends first, and the box takes the epoch of the server's record, so a late command of an older one is refused;
 * - then the sets are closed: nothing is selected, and only root opens a page. A page somebody has open is still read to its end;
 * - a set is deleted only once nobody has a page of it open, and only when told to. Where a process doesn't let itself be looked at,
 *   that isn't known: while a set is there it counts as reading, until the readers are to be ended.
 * The publisher's epoch and lock stay. */
const AS_ROOT = `d=$1 epoch=$2 sets=$3 readers=$4 p=/proc; umask 077; [ ! -L "$d" ] || exit 5
pid() { sed "s|^$p/||; s|/.*||" | sort -u; }
end() { for n in "$@"; do kill -9 "$n" 2>/dev/null; done; }
publishers() { grep -lsa "^# paperclip-hindsight-pages-publishe[r] " $p/[0-9]*/cmdline | pid; }
open() { { LC_ALL=C find $p/[0-9]*/fd -maxdepth 1 -lname "$d/*" ! -lname "$d/.lock*" ! -lname "$d/.epoch*" 2>&1 | sed "/Permission denied/s|.*|$p/unknown/|; /^find:/d"; grep -ls " $d/" $p/[0-9]*/maps; } | pid; }
left() { find "$d" -mindepth 1 -maxdepth 1 ! -name .epoch ! -name .lock "$@"; }
end_publishers() { i=0; while w=$(publishers); [ -n "$w" ]; do [ $i -lt 20 ] || exit 5; end $w; i=$((i+1)); sleep 0.1; done; }
end_publishers
if command -v flock >/dev/null; then { exec 9>>"$d/.lock" && flock -w 3 9; } || exit 5; end_publishers; fi
now=$(cat "$d/.epoch" 2>/dev/null); case $now in ''|*[!0-9]*) now=0;; esac
if [ "$epoch" -gt "$now" ]; then { printf %s "$epoch" > "$d/.epoch.tmp" && mv -f "$d/.epoch.tmp" "$d/.epoch"; } || exit 5; fi
rm -rf -- "$d/current" && left ! -type l -exec chmod -R go-rwx -- {} + || exit 5
known() { open | grep -v unknown; }
if [ -n "$(left)" ]; then r=$(open); else r=$(known); fi; if [ -n "$r" ]; then [ "$readers" = end ] || exit 3; end $(known); sleep 0.2; [ -z "$(known)" ] || exit 3; fi
[ -z "$(left)" ] && exit 0; [ "$sets" = delete ] || exit 4
left -exec rm -rf -- {} + && [ -z "$(left)" ] && [ -z "$(known)" ]`;

/** The folder is root's, so another user goes through sudo. */
const COMMAND = `[ -e "$1" ] || exit 0; s="sudo -n"; [ -O "$1" ] && s=; exec $s /bin/sh -c "$2" pages "$1" "$3" "$4" "$5"`;

export function hindsightPagesRemoval(input: {
  /** The epoch the box takes when its own is lower. */ epoch: number;
  /** false: the sets are only closed, and kept. */ deleteSets: boolean;
  /** true: a process that still has a page open is ended. */ endReaders: boolean;
}) {
  return { command: "/bin/sh", args: ["-c", COMMAND, "pages", HINDSIGHT_PAGES_BASE, AS_ROOT, String(input.epoch),
    input.deleteSets ? "delete" : "keep", input.endReaders ? "end" : "wait"] };
}
