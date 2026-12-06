# Topology

All exchanges and queues are durable and every message is published persistent, so a broker restart keeps
them. `Topology.DeclareAsync` declares everything at start-up of both the producer and the consumer; declaring
an existing queue with the same arguments is a no-op.

```
producer ──► [reliable.work] exchange (direct) ──"work"──► reliable.work queue ──► consumer
                     ▲                                                              │
                     │ dead-letter when the queue TTL expires                       │ handler threw
                     │                                                              ▼
             reliable.delay.5s   (x-message-ttl 5000)    ◄── retry 1 ────────────────┤
             reliable.delay.30s  (x-message-ttl 30000)   ◄── retry 2 ────────────────┤
             reliable.delay.300s (x-message-ttl 300000)  ◄── retry 3 ────────────────┤
                                                                                    │ retry 3 also failed
                                                         reliable.parking-lot  ◄────┘ (x-failure-reason)
```

| Name | Kind | Arguments | Role |
|---|---|---|---|
| `reliable.work` | direct exchange | | entry point for producers and for messages coming back from a delay queue |
| `reliable.work` | queue, bound with key `work` | | the consumer reads here: manual ack, prefetch 5 |
| `reliable.delay.<n>s` | queue, no consumer | `x-message-ttl`, `x-dead-letter-exchange = reliable.work`, `x-dead-letter-routing-key = work` | holds a failed message for n seconds, then the broker sends it back to the work exchange |
| `reliable.parking-lot` | queue, no consumer | | messages that failed every retry, kept for a person to inspect |

## Retry flow

1. The consumer reads `x-attempt` (0 or absent on the first delivery).
2. If the handler throws and a tier is left, the consumer publishes a copy to that tier's delay queue through the
   default exchange, with `x-attempt + 1` and `x-last-error`, waits for the publisher confirm, and only then acks
   the original.
3. When the third retry fails (fourth delivery), the copy goes to `reliable.parking-lot` with
   `x-failure-reason` and `x-parked-at`, again confirm first, ack second.

Three tiers mean three retries and four deliveries in all. The defaults are 5 s, 30 s and 5 min;
`RETRY_TIERS_SECONDS=2,4,6` overrides them (the drill uses that).

Queues are named by their delay because a queue's TTL is fixed when it is declared: redeclaring
`reliable.delay.5s` with another TTL would fail with `PRECONDITION_FAILED`. A different tier set simply gets
its own queues.

## Why one queue per delay, not a per-message TTL on one queue

RabbitMQ only expires messages at the head of a queue. With a per-message TTL (`expiration` property) on a
single delay queue, a 5-minute message at the head blocks a 5-second message behind it until the 5 minutes are
up. With one queue per tier, every message in a queue has the same TTL, so the head is always the next one to
expire and nothing waits longer than its tier.

The delayed-message exchange plugin would avoid the extra queues, but it is a plugin to install and keeps its
schedule on a single node, so it was left out.
