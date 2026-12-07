// and handoff share the remainder after the late-data reserve. Queued input
// is selected later; its allocation applies only at the pre-seal bound.
  - NATIVE_HANDOFF_COMMAND_RESERVE_BYTES;
  // This queued-input calculation retains its 96 KiB allocation, including
  // the no-queued baseline used to classify a queued-input refusal. Prepare
  // and handoff do not know the later claim's candidates and reserve no such room.
  const reserve = Math.max(0, NATIVE_HANDOFF_COMMAND_RESERVE_BYTES - Math.max(0, withoutQueued + shellBytes
    - (NATIVE_TURN_KNOWN_MAX_BYTES - FIRST_TURN_QUEUED_INPUT_MAX_BYTES)));
