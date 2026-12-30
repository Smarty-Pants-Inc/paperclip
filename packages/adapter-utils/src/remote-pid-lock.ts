function shellQuote(value: string) {
  return `'${value.replace(/'/g, `'"'"'`)}'`;
}

// Fork: a sandbox can be put to sleep while a command holds a lock, and the lock then lies on its disk when it wakes. The holder's number can belong to
// another program there, and a holder that was cut off before it wrote one is never found dead: every later command waited to its end, in this sandbox
// for good. So the lock names when its holder began as well: the machine's start and the program's own, because a container that starts anew sees the
// start of its host. That stands in a file of its own (a server of an older build reads `pid` as one number). A lock without a holder counts for a minute.
export function buildRemotePidLockAcquireScript(lockDirExpr: string, timeoutMessage: string): string[] {
  return [
    "lock_holder_start() {",
    '  holder_boot="$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)"',
    `  holder_tick="$(sed 's/.*) //' "/proc/$1/stat" 2>/dev/null | cut -d ' ' -f 20 || true)"`,
    `  if [ -n "$holder_boot" ] && [ -n "$holder_tick" ]; then printf '%s %s\\n' "$holder_boot" "$holder_tick"; fi`,
    "}",
    "attempts=0",
    `while ! mkdir ${lockDirExpr} 2>/dev/null; do`,
    "  holder_pid=\"\"",
    `  if [ -s ${lockDirExpr}/pid ]; then`,
    `    holder_pid="$(cat ${lockDirExpr}/pid 2>/dev/null || true)"`,
    "  fi",
    '  holder_dead=""',
    '  if [ -n "$holder_pid" ]; then',
    `    holder_start="$(cat ${lockDirExpr}/start 2>/dev/null || true)"`,
    '    holder_now="$(lock_holder_start "$holder_pid")"',
    '    if ! kill -0 "$holder_pid" 2>/dev/null; then holder_dead=1; fi',
    '    if [ -n "$holder_start" ] && [ -n "$holder_now" ] && [ "$holder_start" != "$holder_now" ]; then holder_dead=1; fi',
    `  elif [ -n "$(find ${lockDirExpr} -maxdepth 0 -mmin +1 2>/dev/null)" ]; then`,
    "    holder_dead=1",
    "  fi",
    '  if [ -n "$holder_dead" ]; then',
    // Asking about the holder takes a moment. Another one can hold the lock by then: only the lock of the holder that was found dead goes.
    `    [ "$(cat ${lockDirExpr}/pid 2>/dev/null || true)" = "$holder_pid" ] && rm -rf ${lockDirExpr}`,
    "    continue",
    "  fi",
    "  attempts=$((attempts + 1))",
    "  if [ \"$attempts\" -ge 600 ]; then",
    `    echo ${shellQuote(timeoutMessage)} >&2`,
    "    exit 1",
    "  fi",
    "  sleep 0.05",
    "done",
    `lock_holder_start "$$" > ${lockDirExpr}/start`,
    `printf '%s\\n' "$$" > ${lockDirExpr}/pid`,
  ];
}

export function buildRemotePidLockCleanupScript(lockDirExpr: string, cleanupLines: string[]): string[] {
  return [
    "cleanup() {",
    ...cleanupLines.map((line) => `  ${line}`),
    `  rm -rf ${lockDirExpr}`,
    "}",
    "trap cleanup EXIT INT TERM",
  ];
}
