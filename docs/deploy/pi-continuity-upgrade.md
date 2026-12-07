---
title: Upgrade after removing continuous Pi mode
summary: Drain outstanding Pi work on the previous fork build before upgrading
---

Use the [drain query](./pi-continuity-drain.sql) before moving off a fork build that supported our continuous Pi mode. It reports work the old server must finish or return. It does not migrate records or tell you which sessions will resume.

1. **Stop new admissions.** Hold user/API submissions, external triggers and schedules for the instance. Let the old server and its runners finish work they already accepted, including existing retries and pending deliveries.
2. **Run the gate on the primary.** Use a read-only database login and run from the repository root:
   ```sh
   psql "$DATABASE_URL" -X --set=ON_ERROR_STOP=1 --single-transaction \
     -c 'SET TRANSACTION READ ONLY' -f docs/deploy/pi-continuity-drain.sql
   ```
   Every returned row blocks the upgrade. Use the old build's normal completion, retry, Stop/return or visible failed-delivery path. If work cannot settle, coordinate with its owner and do not upgrade in place. Do not delete data or edit a receipt to make the query return zero.
3. **Rerun to zero with writers stopped.** When work has settled, stop the old server, its runners and any other writers. Run the query again on the primary. Require zero rows and keep writes and admissions stopped through the swap. An empty snapshot does not lock the database. If a row remains, stay on the old build and settle it before trying again.

### Rows that are easy to miss

| `kind` | Why it blocks |
| --- | --- |
| `failed_run_future_retry` | A failed run with a resultless `retryable_failure` finalization, no lease, and a future attempt still owns work. [Restart claim conditions](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/native-runtime/native-restart-recovery.ts#L1207-L1227). |
| `cancelled_wake_steering_ack` | A cancelled wake can leave a saved steering acknowledgement. It records acceptance, not an answer. `input_id` is the acknowledged comment. [Wake and ACK writes](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/modules/wake-queue/adapters/queued-comment-board-postgres.ts#L509-L530). |
| `sealed_card_only` | A first-turn receipt can seal an interaction ID with no comment IDs. The new build's replay path reads comments, not those card IDs. `input_id` is the interaction. [Replay path](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/native-runtime/first-turn-queued-input.ts#L286-L298). |
| `recovery_delivery` | A resolved recovery action with `continuationDelivery: pending` still owes delivery. It blocks even if its source run ended or the next attempt is not due. `input_id` is the action. [Pending-delivery query](https://github.com/Smarty-Pants-Inc/paperclip/blob/93221f91/server/src/services/execution-recovery-resolution.ts#L423-L433). |

### Where to run the gate

- **Road upgrade:** The road's upgrade step runs the drain. It requires zero rows on the primary with writers stopped before it swaps the build.
- **HQ move:** Hold admissions and let the old work settle. With all old writers stopped, run the drain once on the primary and read back zero rows before cutover. If it returns any rows, do not cut over.
- **Kept TEST server:** If the server ever had continuous Pi mode enabled, do not upgrade it in place. Create a fresh TEST server instead. A zero drain result does not change this rule.

The new build ignores the old setting in an agent's adapter config. It does not accept the `continuous` stamp in saved run input for resume. Do not rewrite old stamps or remove archives. An incompatible checkpoint is not a reason to delete task or chat history.
