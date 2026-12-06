# The duplicate window

The consumer commits the SQL transaction (inbox row + business effect) and **then** acks the message. Between
the two there is a window:

```
 receive ──► BEGIN ──► INSERT inbox ──► handler effect ──► COMMIT ──► (window) ──► ack
```

If the process dies, the connection drops or the broker restarts inside that window, the work is committed but
the broker never got the ack. The broker redelivers the message (with the redelivered flag set) to the next
consumer.

## What covers it

The inbox. The redelivered message tries `INSERT INTO dbo.inbox` with the same message id, hits the primary key
(error 2627), and the consumer logs `duplicate-skipped` and acks without running the handler. The effect stays
applied once.

Acking first and committing second would close this window but open a worse one: a crash after the ack and
before the commit loses the message. At-least-once delivery plus an idempotent consumer accepts the duplicate
and makes it harmless instead.

## Where else duplicates come from

- **The producer.** If the connection drops after the broker stored a message but before the confirm reached
  the producer, `ReliablePublisher` publishes it again. Same message id, so the inbox absorbs it.
- **The retry path.** A copy is published to a delay queue, confirmed, and then the ack of the original fails.
  Both the original and the copy come back; whichever commits first wins, the other is a duplicate. If the
  original fails again, it schedules its own retry; the inbox still allows at most one successful effect.

## How it is demonstrated

`drill.ps1` drill (b), step 5:

1. Starts the consumer with `FAULT_CRASH_AFTER_COMMIT=1`. After a commit, the consumer logs
   `fault-crash-after-commit` and kills its own process before acking.
2. Publishes `window-001`. The consumer commits it and dies.
3. Checks: one effect row for `window-001`, and `window-001` back in `reliable.work` as ready.
4. Starts a normal consumer. It receives `window-001` redelivered, logs `duplicate-skipped`, acks.
5. Checks: still one effect row.

Drill (d) shows the same window happening naturally: messages committed while the broker was restarting could
not be acked, came back after the restart and were skipped as duplicates. See `evidence/drill-output.txt`.

## Limit

The inbox only protects within its retention. If inbox rows are deleted after 7 days, a duplicate that arrives
later is processed again. Retention must be longer than the longest time a message can still be redelivered or
replayed.
