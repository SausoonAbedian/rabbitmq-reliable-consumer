# ADR: producer-side outbox (note only, not built)

**Status:** noted, not implemented.

## Context

This repo makes the **consumer** safe: at-least-once delivery, an inbox for idempotency, retries and a parking
lot. The producer here only publishes; it does not also write to a database.

A real producer usually does both: save an order, then publish "order created". That is two systems with no
shared transaction (the dual-write problem):

- save, then publish, and the publish fails: the order exists but nobody hears about it;
- publish, then save, and the save fails: consumers act on an order that does not exist.

Publisher confirms do not solve this. They tell you the broker has the message, not that the database commit
and the publish both happened.

## Option: transactional outbox

Write the business row and an `outbox` row in the same database transaction. A separate relay reads unsent
outbox rows, publishes them with confirms, and marks them sent. A crash between publish and mark means the relay
publishes again, which is a duplicate, and the consumer's inbox already handles that. Outbox on the producer and
inbox on the consumer are the two halves of the same at-least-once design.

Costs: an extra table and write per message, a relay process to run and monitor, publish latency equal to the
relay's polling interval (or change data capture to avoid polling), and outbox retention.

## Decision

Not built in this project: there is no producer-side database write to protect, and adding one only to show an
outbox would double the scope. The consumer side is built so that a producer with an outbox could be added
without changing it.
