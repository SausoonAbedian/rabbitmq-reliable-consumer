# rabbitmq-reliable-consumer

A RabbitMQ consumer in C# on the raw client (RabbitMQ.Client 7.3.0) that survives consumer crashes, duplicate
messages, poison messages and a broker restart. Delivery is at-least-once, made safe by an idempotent consumer
with a SQL Server inbox table, tiered delay-queue retries and a parking-lot queue. A script runs four failure
drills and prints a pass/fail table; its unedited output is in [`evidence/drill-output.txt`](evidence/drill-output.txt).

This is a personal portfolio project, not used in production. It does not claim exactly-once delivery, an
outbox, Kafka or clustering.

## What this proves

- **No message lost when the consumer dies.** Killed mid-message with 5 messages unacked: the SQL transaction
  rolled back, all 5 came back, all 5 were applied after the restart.
- **Duplicates are harmless.** One message id published 5 times: 1 effect row, 4 skipped. A crash between the
  commit and the ack: the redelivery is skipped, still 1 effect row.
- **Failures are retried, then parked, not lost or looped.** A poison message is retried 3 times through delay
  queues and lands in a parking lot with an `x-failure-reason` header; a broker restart in the middle of
  consuming and publishing loses nothing (40 of 40 applied once).

## Key decision

At-least-once delivery plus an idempotent consumer, instead of chasing exactly-once. The inbox row and the
business effect commit in one SQL transaction, and the message is acked only after the commit. Where that leaves a
window (committed, not yet acked) and what covers it: [`docs/duplicate-window.md`](docs/duplicate-window.md).
Retries use one delay queue per tier rather than a per-message TTL: [`docs/topology.md`](docs/topology.md).

## Run it

You need Docker Desktop (Linux containers, about 6 GB of memory), the .NET 10 SDK and Windows PowerShell 5.1 (the script is written to
run in PowerShell 7 too, but was only tested in 5.1). You do not need a local `sqlcmd`, because the script uses the one inside the SQL Server container.

```powershell
docker compose up -d       # wait until both services show (healthy) in: docker compose ps
./drill.ps1
```

If PowerShell refuses to run scripts (the Windows default execution policy), run it like this instead:

```powershell
powershell -ExecutionPolicy Bypass -File .\drill.ps1
```

Compose holds only RabbitMQ 4.2 (management UI at http://localhost:15672) and SQL Server 2022 (host port 14330,
so a local SQL Server on 1433 is untouched). With the images already downloaded, both were healthy 8 s after
`docker compose up -d` on an empty volume.

`drill.ps1` builds the solution, applies `sql/001_inbox.sql` (safe to run again), and for each drill starts
clean (queues purged, tables truncated) and starts the consumer itself as a host process, keeping its process id
so it can kill it. It prints every check and then this table:

```
drill             result processed duplicate-skipped retried parked  note
a crash           PASS           5                 0       0      0  redelivered 5, lost 0
b duplicates      PASS           1                 5       0      0  window-001 committed by the killed run, then skipped
c poison          PASS           1                 0       4      1  parked after 4 deliveries; lab tiers 2,4,6 s
d broker restart  PASS          40                 5       0      0  40 of 40 applied once; restart 2.9 s
```

The whole run took 112 s. The real retry delays are 5 s, 30 s and 5 min; for the poison drill the script sets
`RETRY_TIERS_SECONDS=2,4,6` and says so in its output, so that drill took 13 s instead of about 5.5 minutes.

Logins are dev-only values for disposable containers: RabbitMQ `dev` / `dev`, SQL Server `sa` /
`Reliable_Dev_Pass1`. RabbitMQ's default `guest` login only works from inside the container, and the consumer
runs on the host, so compose creates the `dev` user.

### The drills

| Drill | What the script does | What it checks |
|---|---|---|
| **a. crash** | Publishes a message that spends 15 s in the handler and 4 normal ones behind it; kills the consumer with `Stop-Process -Force` while the slow one is in its handler; restarts it | right after the kill: 0 effect rows (the SQL transaction rolled back) and all 5 messages back in the queue; after the restart: 5 effect rows, 5 distinct ids, 5 deliveries flagged redelivered, nothing lost |
| **b. duplicates** | Publishes one message id 5 times. Then starts the consumer with `FAULT_CRASH_AFTER_COMMIT=1`, which kills itself after the commit and before the ack, and restarts it normally | 1 effect row and 4 `duplicate-skipped`; for the crash: the effect is committed, the message comes back unacked, the redelivery is skipped, still 1 effect row |
| **c. poison** | Publishes a message that always fails and one that fails only on its first delivery, with lab tiers 2, 4, 6 s | poison: 4 deliveries, 3 retries with delays 2, 4, 6 s, then the parking lot with an `x-failure-reason` header (read back through the management API); fail-once: 1 retry, then processed |
| **d. broker restart** | Publishes 20 slow messages; starts a producer publishing 20 more in the background; runs `docker compose restart rabbitmq` with messages in flight | producer gets 20 confirms (it retried 7 times while the broker was down), consumer logs `connection-recovered`, 40 distinct ids, 40 effect rows (none applied twice), queues empty |

In drill (d), 5 messages that committed while the broker was down could not be acked; they came back and were
skipped as duplicates. That is the duplicate window happening without fault injection.

### Run the pieces by hand

```powershell
dotnet run --project src/Reliable.Consumer
dotnet run --project src/Reliable.Producer -- --count 10
dotnet run --project src/Reliable.Producer -- --count 5 --id same-id         # one id, five times
dotnet run --project src/Reliable.Producer -- --count 1 --kind fail-once     # retried once after 5 s
dotnet run --project src/Reliable.Producer -- --count 1 --kind poison        # parked after about 5.5 minutes
```

Producer kinds: `normal`, `slow` (`--slow-ms`), `fail-once`, `poison`. Consumer settings come from environment
variables: `RETRY_TIERS_SECONDS`, `PREFETCH` (default 5), `RABBITMQ_HOST` (default `127.0.0.1`),
`SQL_CONNECTION_STRING`, and `FAULT_CRASH_AFTER_COMMIT=1` for the duplicate-window drill.

## How it works

```
producer ── persistent + confirm ──► reliable.work ──► consumer (manual ack, prefetch 5)
                                          ▲                │
                                          │ TTL expires    │ BEGIN; INSERT inbox; handler effect; COMMIT; ack
                                          │                │ duplicate id → skip, ack
                              reliable.delay.5s/30s/300s ◄─┤ handler threw → copy to next tier (confirm), ack
                                                           └ 3rd retry failed → reliable.parking-lot (confirm), ack
```

- **Producer**: persistent messages to durable queues, publisher confirms (each publish waits for the broker's
  ack), a message id in the standard `message-id` property and `x-attempt` = 0. While the broker is down it
  retries every second, for up to 90 s.
- **Consumer**: manual acks, prefetch 5, one JSON log line per event with the message id on every line.
- **Inbox**: `dbo.inbox` has a primary key on the message id. The insert runs first, in the same transaction as
  the handler's effect; a duplicate fails on the key (error 2627) and is acked without running the handler.
- **Retries**: on failure the consumer publishes a copy to the next delay queue with `x-attempt + 1` and
  `x-last-error`, waits for the confirm, then acks the original. Delay queues have no consumer: when their TTL
  expires the broker dead-letters the message back to the work exchange. When the third retry fails, the copy
  goes to `reliable.parking-lot` with `x-failure-reason` and `x-parked-at`.
- **Recovery**: the client's automatic connection and topology recovery reconnects after a broker restart and
  re-registers the consumer.

## Where to look

| Path | What |
|---|---|
| `src/Reliable.Messaging/` | the reusable part: topology, headers, retry policy, publisher with confirms, consumer loop, inbox, and the handler interface |
| `src/Reliable.Messaging/IMessageHandler.cs` | the seam: one method that gets the message plus the SQL connection and transaction |
| `src/Sample.Contracts/OrderMessage.cs` | the sample's message contract, linked into the producer and the consumer; not part of the reusable folder |
| `src/Reliable.Consumer/` | the host process and the sample handler (`OrderLineHandler`, one row in `dbo.order_lines` per message) |
| `src/Reliable.Producer/` | command-line producer used by the drills |
| `sql/001_inbox.sql` | inbox and effect tables, plus a retention example |
| `drill.ps1` | the four drills |
| `docs/` | topology, the duplicate window, the outbox note |

Another service can copy `src/Reliable.Messaging` unchanged and supply its own `IMessageHandler` and message
contract. `TopologyNames` gives each service its own queues (prefix `bookings` gives `bookings.work`,
`bookings.delay.5s`, `bookings.parking-lot`; this repo uses the prefix `reliable`), the consumer can handle several
deliveries at once (`concurrency`, default 1), and the handler sees the correlation id and every header.
`OrderLineHandler` is the only class that implements the interface here.

## Recover a parked message

Fix the cause first: a parked message has already failed 4 times, and moving it back keeps its `x-attempt`
header, so if it fails once more it goes straight back to the parking lot.

1. Look at it: management UI → Queues → `reliable.parking-lot` → Get messages, with Ack mode
   "Nack message requeue true". The `x-failure-reason` header says why it was parked.
2. Enable the shovel plugins (once per container):

   ```powershell
   docker compose exec rabbitmq rabbitmq-plugins enable rabbitmq_shovel rabbitmq_shovel_management
   ```

3. Move the messages, either:
   - in the management UI: Queues → `reliable.parking-lot` → Move messages → destination queue `reliable.work`;
     or
   - with a one-off shovel that moves what is there now and then deletes itself (run from Git Bash or a Linux
     shell; Windows PowerShell 5.1 mangles the quotes in the JSON):

     ```bash
     docker compose exec rabbitmq rabbitmqctl set_parameter shovel recover-parked \
       '{"src-protocol":"amqp091","src-uri":"amqp://","src-queue":"reliable.parking-lot","src-delete-after":"queue-length","dest-protocol":"amqp091","dest-uri":"amqp://","dest-exchange":"reliable.work","dest-exchange-key":"work"}'
     ```

There is deliberately no replay command in the app.

## Trade-off

- **At-least-once plus an idempotent consumer, not exactly-once.** Exactly-once delivery across a network
  boundary is not achievable; what can be had is an effect applied once. The cost is one extra insert per message
  and an inbox table that needs retention longer than any redelivery or replay can arrive (a commented example
  is in `sql/001_inbox.sql`). The handler's effect must be in the same database as the inbox for the single
  transaction to work.
- **Raw client, not MassTransit.** MassTransit would provide retries, an inbox/outbox and topology out of the
  box. Building them on the raw client shows what those features do. Licence, checked on 2026-12-06: MassTransit
  v8 stays open source (Apache 2.0) and gets security patches; v9 and later are commercial and need a paid
  licence ([v9 announcement](https://masstransit.io/introduction/v9-announcement)). The cost of the raw client is
  code to own: recovery behaviour, header handling and retry plumbing.
- **Tiered delay queues, not a per-message TTL.** RabbitMQ only expires messages at the head of a queue, so with
  per-message TTLs a 5-minute message blocks a 5-second one behind it. One queue per tier keeps every TTL in a
  queue equal. The cost is one queue per tier and fixed tiers (a new delay means a new queue).

## What is deliberately not here

- **A producer-side outbox.** The producer here writes no database row, so there is no dual write to protect.
  The problem and the transactional outbox are written up in [`docs/adr-outbox.md`](docs/adr-outbox.md).
- **Kafka.** Kafka keeps a log that consumers read by offset instead of acking individual messages, so retries
  and parking are built differently (retry topics, a dead-letter topic, committing offsets after processing). The
  inbox idea carries over: Kafka consumers also see duplicates after a crash between processing and the offset
  commit. Not used here.
- Clustering, quorum queues and a replay command.
- MassTransit or any other messaging framework.
- An automated test suite: the drills are demonstrations with pass/fail checks and an exit code.

## Done checklist

- [x] `docker compose up -d; ./drill.ps1` prints a pass/fail table for the 4 drills: [`evidence/drill-output.txt`](evidence/drill-output.txt)
- [x] Duplicate drill: effect applied once, duplicates counted
- [x] Crash drill: no message lost, redelivery count reported (5)
- [x] Poison message lands in the parking lot with the `x-failure-reason` header
- [x] Duplicate window documented and demonstrated: [`docs/duplicate-window.md`](docs/duplicate-window.md)
- [x] Drill output committed as a text file, unedited

## Lesson from building it

The first drill run took about 20 s per producer start. On Windows, `localhost` resolves to IPv6 `::1` first,
which the Docker port mapping did not answer, and the client fell back to IPv4 only after a connect timeout. The
default host is now `127.0.0.1`.

## Versions used

Windows 11, Docker Desktop (Docker 29.9.2), .NET 10, RabbitMQ 4.2.9 (`rabbitmq:4.2-management`),
RabbitMQ.Client 7.3.0, SQL Server 2022 Developer 16.0 (`mcr.microsoft.com/mssql/server:2022-latest`),
Microsoft.Data.SqlClient 8.0.0. Tested on Windows 11 with Docker Desktop only; macOS and Linux are untested.
SQL Server images are x86-64 only, so this does not run natively on ARM machines.

## Troubleshooting

- **Ports in use** (5672, 15672, 14330). Stop the other service or change the host ports in `docker-compose.yml`.
- **The drill fails at the start.** SQL Server or RabbitMQ is not healthy yet; wait for `(healthy)` in
  `docker compose ps`. The first start also downloads the images, which takes longer.
- **The SQL Server container exits.** Not enough Docker memory; raise the limit (`.wslconfig` on Windows).
- **The poison drill is slow.** It uses lab tiers 2, 4, 6 s. With the default tiers a poison message takes about
  5.5 minutes to reach the parking lot.
- **Drill (d) fails.** Reconnection timing varies by machine. The script waits a bounded time and reports a
  FAIL rather than hiding it; run it again and read the consumer log in `logs/d1-broker-restart.log`.
- **A consumer keeps running after an interrupted drill.** Stop the `dotnet` process running
  `Reliable.Consumer.dll` (`Get-Process dotnet`, then `Stop-Process -Id <id>`).

## Stop and clean up

```powershell
docker compose down -v
```

## License

MIT
