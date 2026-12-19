# Architecture Decision Records (ADRs)

| Field | Value |
|---|---|
| Status | **Proposed — awaiting approval** |
| Related | [architecture.md](../architecture.md) · [HLD.md](../HLD.md) · [LLD.md](../LLD.md) · [database-design.md](../database-design.md) · [kafka-event-design.md](../kafka-event-design.md) |

Each ADR below records the decision summarized in [architecture.md §13](../architecture.md#13-architectural-decision-records-summary). Full implementation details live in the linked design documents; this directory keeps the concise decision record per topic.

---

## ADR-001 — Database per Service; No Shared Schema

- **Status:** Proposed
- **Context:** Multiple bounded contexts (identity, catalog, scheduling, inventory, booking, payments, notifications) with independent scaling and failure domains. A shared database would couple releases, hide ownership and invite cross-domain transactions.
- **Decision:** Each owning service has its own PostgreSQL database and Flyway history (`user_db`, `movie_db`, `theatre_db`, `show_db`, `inventory_db`, `booking_db`, `payment_db`, `notification_db`). No cross-service foreign keys or direct database access; integrations occur via REST or Kafka. Technical tables (`outbox_events`, `processed_events`) are replicated by migration in each database that needs them.
- **Consequences:** Independent deploys/scaling and clear ownership, but more operational databases/backups/migrations and eventual consistency between contexts. Search-service uses only Elasticsearch (derived read model).
- **References:** [database-design.md §1](../database-design.md#1-principles), [architecture.md §3](../architecture.md#3-service-interaction-rules)

---

## ADR-002 — PostgreSQL Is Seat Authority; Redis Is a Contention Filter

- **Status:** Proposed
- **Context:** Concurrent seat selection must never double-book, including across replicas, retries, expiry and Redis outages. Redis locks alone are not durable and cannot provide transactional all-or-nothing multi-seat guarantees.
- **Decision:** PostgreSQL decides allocation using per-show row locking, conditional updates, version checks, state CHECK constraints and a partial unique index on active `seat_allocations`. Redis Lua placeholders reduce contention and reject obviously conflicting requests quickly, but never authorize a booking. New lock acquisition fails closed (`503`) when Redis is unavailable; release/confirm/expiry correctness never depends on Redis. Expiry uses PostgreSQL `now()` and strict no-confirm-after-expiry.
- **Consequences:** Correctness is independent of Redis and resilient to stale cache entries; hot shows serialize on seat rows/parent counter and Redis outage blocks new lock acquisition until recovered. Capacity planning must treat PostgreSQL as the authoritative write path.
- **References:** [architecture.md §4](../architecture.md#4-seat-inventory-concurrency-model-most-critical), [LLD.md §8](../LLD.md#8-inventory-service-inventory-service--critical-core), [database-design.md §7](../database-design.md#7-inventory-service--inventory_db)

---

## ADR-003 — Orchestrated Booking/Payment Saga, Choreography for Derived Side Effects

- **Status:** Proposed
- **Context:** Booking, seat locking, payment capture and refunds require ordered steps, explicit compensation and visibility when things go wrong. Search indexing and notifications are derived and can lag.
- **Decision:** Booking-service is the Saga orchestrator with persisted state in `booking_sagas` and idempotent synchronous inventory/payment commands. Payment outcomes return via Kafka. Derived consumers (search, notification) use choreography. No distributed transaction/XA is attempted.
- **Consequences:** More orchestration code and state machine in booking-service, but centralized observability, recovery workers and deterministic compensation. Intermediate states (`PENDING`, `REFUND_PENDING`, `UNKNOWN`) must be exposed honestly in APIs.
- **References:** [architecture.md §5](../architecture.md#5-booking--payment-saga), [sequence-diagrams.md](../sequence-diagrams.md)

---

## ADR-004 — Transactional Outbox, At-Least-Once Kafka, Idempotent Consumers

- **Status:** Proposed
- **Context:** Publishing to Kafka inside a database transaction is unsafe; dual writes can lose or phantom events. Kafka may redeliver, reorder across topics or replay after consumer restarts.
- **Decision:** Every producer inserts an `outbox_events` row in the same local transaction as business state; a relay publishes after commit with Kafka acks and marks rows published. Consumers apply business state and insert `(eventId, consumerGroup)` into `processed_events` in one transaction, with state-machine/version/unique guards as a second layer. Retry topics and `.dlq` isolate poison messages.
- **Consequences:** Temporary duplicates are tolerated by design and effectively-once effects are achieved through idempotency. No XA/2PC. Outbox backlog must be monitored and drained; consumers must not rely on global cross-topic ordering.
- **References:** [kafka-event-design.md](../kafka-event-design.md), [database-design.md §2](../database-design.md#2-shared-technical-table-patterns-replicated-per-database)

---

## ADR-005 — Elasticsearch as Asynchronous Derived Read Model

- **Status:** Proposed
- **Context:** Public discovery/search requires multi-field filtering, sorting and relevance at read-heavy scale, while transactional catalog data belongs in service PostgreSQL databases.
- **Decision:** Search-service owns Elasticsearch indices (`movies`, `theatres`, `shows` aliases) populated from catalog events (`movie.changed`, `theatre.changed`, `show.changed`) and indicative availability events (`seat.locked`, `seat.released`). Search data is rebuildable, never used to authorize seat locking or payment, and is corrected by periodic reconciliation and alias-swap reindexing. On Elasticsearch outage, search APIs return `503` rather than fabricated results; authoritative seat maps and booking decisions remain PostgreSQL-backed.
- **Consequences:** Search is eventually consistent and additional index maintenance/reconciliation is needed. Search can scale and evolve independently, and index rebuilds do not impact transactional services.
- **References:** [architecture.md §8](../architecture.md#8-search-and-cache-architecture), [database-design.md §11](../database-design.md#11-search-service--elasticsearch-read-models)

---

## ADR-006 — JWT at the Edge and Downstream; Service Tokens for Internal Calls

- **Status:** Proposed
- **Context:** Services are stateless and independently deployed, so gateway-only authentication would allow spoofing inside the network. Internal endpoints must not be reachable publicly.
- **Decision:** User access tokens are short-lived RS256 JWTs validated by API Gateway and again by each service against user-service JWKS; role and ownership checks are enforced in services. Internal `/internal/**` endpoints are never Gateway-routed and require short-lived client-credentials service JWTs (proposed issuer: user-service internal `POST /oauth2/token`, RS256, audience = target service, operation scope) obtained with per-service client credentials. Correlation IDs propagate through HTTP and Kafka.
- **Consequences:** Stronger zero-trust posture at the cost of JWKS caching/key rotation handling and service-token client configuration per integration. Service-to-service latency includes token handling (cached tokens).
- **References:** [LLD.md §12](../LLD.md#12-security-observability-and-cross-service-mechanics-implementation-detail), [api-specification.md §1](../api-specification.md#1-conventions)

---

## ADR-007 — Strict No-Confirm-After-Expiry with Automatic Refund

- **Status:** Proposed
- **Context:** Allowing a grace window after lock expiry creates races with another customer acquiring the released seats and makes double-booking prevention dependent on timing margins. Payment capture can still arrive late from a provider or client.
- **Decision:** Lock expiry and confirmation use database time. Any confirmation after `expires_at <= now()` is rejected, and the Saga never calls confirm for a non-PENDING/past-expiry booking. Captured money that cannot be confirmed (expired lock, rejected confirm, or capture arriving after booking expiry/failed/cancelled) never produces `CONFIRMED`; the booking transitions to `REFUND_PENDING` (including from `FAILED`, `EXPIRED` or `CANCELLED` late-capture states), the Saga releases seats idempotently and requests a full automatic refund, and payment-service emits `payment.refunded` on provider-confirmed completion, moving the booking to `REFUNDED`. No confirmation is inferred from client claims.
- **Consequences:** A small number of legitimate but late payments are refunded instead of confirmed. Double-booking risk is minimized and the outcome is deterministic. Refund automation/reconciliation and clear customer notifications are mandatory.
- **References:** [architecture.md §5–§6](../architecture.md#5-booking--payment-saga), [kafka-event-design.md §4.6–§4.9](../kafka-event-design.md#46-paymentsuccess)

---

## ADR-008 — Booking Service Owns Saga State; Payment Service Owns Money State

- **Status:** Proposed
- **Context:** Booking lifecycle and payment lifecycle overlap but have different invariants: bookings own seat/payment orchestration and cancellation; payment-service owns payment attempts, provider references, webhooks and refunds.
- **Decision:** `booking_sagas` belongs to booking-service; `payments`, `payment_attempts`, `refunds`, `webhook_events` belong to payment-service. Booking initiates payment through payment-service APIs (client calls `POST /payments`; payment-service verifies booking context synchronously). Payment outcomes travel to Booking via Kafka events and booking queries internal payment status for recovery. Neither service writes the other's state; late payment outcomes trigger compensation rather than rewriting confirmed bookings.
- **Consequences:** Two state machines must be reconciled via events, idempotent APIs and periodic workers, but money and booking authority remain unambiguous. Operators can inspect payment provider truth separately from Saga progress.
- **References:** [architecture.md §6–§7](../architecture.md#6-payment-architecture), [LLD.md §9–§10](../LLD.md#9-booking-service-booking-service--saga-orchestrator)

---

## Decision Log Summary

| ADR | Decision | Primary trade-off |
|---|---|---|
| 001 | Database per service; no shared schema | Operational overhead vs independent ownership/scaling |
| 002 | PostgreSQL is seat authority; Redis is a pre-check filter | More DB load on Redis outage vs strong correctness |
| 003 | Orchestrated Saga for booking/payment; choreography for derived effects | Orchestrator complexity vs centralized recovery/visibility |
| 004 | Transactional Outbox + at-least-once Kafka + idempotent consumers | Duplicates must be tolerated vs no XA/2PC |
| 005 | Elasticsearch as asynchronous derived read model | Eventual search consistency vs isolation/scale |
| 006 | JWT at edge and downstream; service tokens internal | Validation/token plumbing vs zero trust |
| 007 | Strict no-confirm-after-expiry with automatic refund | Some late payments refunded vs deterministic double-booking safety |
| 008 | Booking owns Saga; Payment owns money state | Reconciliation work vs clear ownership |

All ADRs remain **Proposed** until the architecture sign-off gate in [HLD.md](../HLD.md) is approved.
