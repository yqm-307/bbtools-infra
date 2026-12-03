# ADR 0027 — Redis Sentinel control plane and master generations

- Status: accepted for Redis #163 Sentinel slice
- Scope: Redis pool topology ownership

## Context

A Redis pool can have a stable data endpoint while a Sentinel quorum reports that the monitored master moved. Sentinel traffic must not consume a data slot, share a data Session, or become a Cluster router. A master change also must not leave old data connections usable after the new endpoint is published.

## Decision

`CoRedisPool` optionally owns a separate set of Sentinel control clients and a monitored master name. Sentinel addresses are tried in order until one returns a valid `SENTINEL get-master-addr-by-name` pair. The result is an IPv4 or IPv6 data address. Sentinel clients are never returned by `Acquire`, `AcquireSession`, or any typed data command.

The pool stores a monotonically increasing master generation. A successful discovery that changes the endpoint increments the generation and explicitly rebuilds every data slot. The old slot clients are marked retired while holding the pool topology lock, removed from the available queue, and closed outside the lock. Borrowers from the old generation finish with their existing connection settlement. A new borrower cannot receive an old-generation client.

`Connect` is the explicit topology operation. It discovers the master before building or rebuilding data slots, then publishes a complete new generation only after every requested data connection is ready. Discovery failure leaves the current published generation intact when one exists. An initial discovery failure leaves the pool unready. No command retries or writes are replayed across a generation change.

A data command that fully writes a request and loses the reply keeps the existing `RequestCommitted` and `OutcomeUnknown` result and retires its physical connection. Sentinel control failures are discovery errors and do not classify a data request as unknown.

## Consequences

- Control and data connections have separate ownership, lifetimes, and accounting.
- Failover is observable through generation changes and explicit rebuild, with no hidden reconnect.
- A configured pool must call `Connect` again to repair failed data slots or apply a newly discovered master.
- Sentinel authentication and TLS use the control client's own handshake configuration. Data handshake configuration remains separate.
- Sentinel does not provide slot routing, replica reads, or Cluster semantics.

## Verification contract

The isolated Sentinel fixture must cover multi-address discovery, discovery failure, master switch and generation publication, old-master retirement, explicit repair, and a fully-written unknown data write result. Missing Sentinel infrastructure is reported as blocked.
