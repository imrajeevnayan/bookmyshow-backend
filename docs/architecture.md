# Architecture Deep Dive — BookMyShow Microservices Backend

| Field | Value |
|---|---|
| Status | **Proposed — awaiting approval** |
| Version | 1.0 |
| Companion docs | [HLD.md](HLD.md) · [LLD.md](LLD.md) · [database-design.md](database-design.md) · [kafka-event-design.md](kafka-event-design.md) · [api-specification.md](api-specification.md) · [sequence-diagrams.md](sequence-diagrams.md) |

This document explains the architectural decisions, interaction rules, consistency guarantees, failure handling and risks behind the HLD.

---

## 1. Architecture Drivers and Constraints

| Driver | Architectural consequence |
|---|---|
| No double booking under concurrency | Inventory is a dedicated service; PostgreSQL row locks + conditional updates + unique indexes are authoritative; Redis only accelerates rejection |
| No shared database / no distributed transaction | Database per service; Saga with compensation; Transactional Outbox; idempotent commands and events |
| Payment uncertainty | Explicit `UNKNOWN` payment state; provider is queried/reconciled; webhooks verified and deduplicated; no confirmation from client claims |
| Read-heavy discovery, write-heavy bursts | Separate search read model (Elasticsearch), cache-aside Redis, stateless services, HPA, bounded pools |
| Fault isolation | Timeouts, circuit breakers, bulkheads, retry budgets, DLQs, graceful degradation without false success |
| Auditability and operations | Correlation IDs, event envelopes, histories, webhook log, outbox/inbox, domain metrics and alerts |
| Required stack | Java 21, Spring Boot 3, Spring Cloud Gateway, Eureka, OpenFeign, Resilience4j, PostgreSQL, Flyway, Redis, Kafka, Elasticsearch, Actuator/Prometheus/Grafana/OpenTelemetry/Jaeger |

---

## 2. System Architecture

```mermaid
flowchart TB
    subgraph Edge
        CL[Web / Mobile / Admin]
        GW[api-gateway<br/>reactive Spring Cloud Gateway<br/>JWT · RBAC · rate limit · correlation ID]
    end

    subgraph Core[Core Services]
        US[user-service]
        MS[movie-service]
        TS[theatre-service]
        SS[show-service]
        SES[search-service]
    end

    subgraph Transactional[Transactional Services]
        IS[inventory-service]
        BS[booking-service]
        PS[payment-service]
    end

    subgraph Async[Asynchronous Services]
        NS[notification-service]
    end

    subgraph Data[Data Stores — one owner each]
        UDB[(user_db)]
        MDB[(movie_db)]
        TDB[(theatre_db)]
        SDB[(show_db)]
        IDB[(inventory_db)]
        BDB[(booking_db)]
        PDB[(payment_db)]
        NDB[(notification_db)]
        RL[(redis-locks)]
        RC[(redis-cache + rate limit)]
        ES[(Elasticsearch)]
    end

    subgraph Messaging
        K[(Kafka)]
    end

    REG[Eureka registry]
    CFG[Spring Cloud Config]
    OBS[Prometheus / Grafana / Jaeger / logs]
    SP[Sandbox Payment Provider]

    CL --> GW
    GW --> US & MS & TS & SS & SES & IS & BS & PS
    GW -.->|/webhooks| PS
    US --> UDB
    MS --> MDB
    TS --> TDB
    SS --> SDB
    IS --> IDB
    BS --> BDB
    PS --> PDB
    NS --> NDB
    US & MS & TS & SS & SES & IS & BS & PS & NS --> REG
    US & MS & TS & SS & SES & IS & BS & PS & NS -.-> CFG
    GW & US & MS & TS & SS & SES & IS & BS & PS & NS --> RC
    IS --> RL
    SES --> ES
    MS & TS & SS -.-> RC

    SS -->|REST| MS
    SS -->|REST| TS
    SS -->|REST| IS
    BS -->|REST| IS
    BS -->|REST| PS
    PS -->|REST| BS
    PS --> SP

    US & MS & TS & SS & IS & BS & PS -.->|outbox relay| K
    K -.-> SES
    K -.-> NS
    K -.-> BS
    K -.-> PS
    K -.->|audit/analytics group| OBS

    Core & Transactional & Async & GW -.-> OBS
```

### 2.1 Runtime and deployment style

- Each service is an independent Spring Boot application with its own build artifact, configuration, secret set, database credentials, Flyway migration chain, container image and Kubernetes Deployment/Service/HPA.
- Stateless application pods; state lives in PostgreSQL, Redis, Kafka or Elasticsearch. Sessions are not sticky because auth is token-based.
- Spring Cloud Gateway + Eureka + `lb://service-name` routing; Config Server (or Kubernetes ConfigMaps) supplies environment configuration and feature flags. Service discovery failure should not permanently break routing: Gateway can be configured with static fallback URIs for critical routes.
- No shared "common business" JAR. Only unavoidable cross-cutting technical concerns (e.g. correlation-ID filter contract or OpenAPI models in the future) may be duplicated per service to preserve independent deployability. Sharing DTO classes across services is discouraged; each service owns its API/event models and validates its own inputs.

---

## 3. Service Interaction Rules

### 3.1 Synchronous interactions

| Call | Endpoint (internal unless public) | Idempotent? | Timeout | Resilience | On failure |
|---|---|---|---|---|---|
| Gateway → user-service | `GET /.well-known/jwks.json` | Yes (cached) | 1 s | Local cache + CB | Existing tokens still validated from cache; login/register unavailable → 503 |
| show-service → movie-service | `GET /internal/v1/movies/{id}/summary` | Yes | 800 ms | CB + 1 retry | Show remains DRAFT |
| show-service → theatre-service | `GET /internal/v1/screens/{id}/layout` | Yes | 1.5 s | CB + 1 retry | Show remains DRAFT |
| show-service → inventory-service | `PUT /internal/v1/shows/{showId}/inventory` | Yes (showId natural key) | 3 s | CB + 2 retries jittered | Show remains DRAFT; activation worker retries |
| booking-service → inventory-service | `GET /internal/v1/seat-locks/{lockId}/quote` | Yes | 1 s | CB + 1 retry | 503; no booking |
| booking-service → inventory-service | `POST /internal/v1/seat-locks/{lockId}/claim` | Yes | 1.5 s | CB, bounded retry by recovery worker | Definitive rejection → booking `FAILED`; unknown outcome → create returns 201 `PENDING` and recovery resolves the claim |
| booking-service → inventory-service | `POST /internal/v1/seat-locks/{lockId}/confirm` | Yes (key `confirm:{bookingId}`) | 2 s | CB, bounded retry + Saga recovery | On rejection → refund path; on unknown → keep `CONFIRMING_SEATS` and retry |
| booking-service → inventory-service | `POST /internal/v1/seat-locks/{lockId}/release` | Yes | 1.5 s | CB + retry | TTL sweeper is backstop |
| booking-service → inventory-service | `POST /internal/v1/bookings/{bookingId}/release-seats` | Yes | 2 s | CB + retry | Cancellation stays `REFUND_PENDING`; recovery retries; seats still not double confirmed |
| booking-service → payment-service | `GET /internal/v1/payments/by-booking/{bookingId}/status` | Yes | 1 s | CB, short timeout | Expiry worker proceeds conservatively (expire; late success refunded) |
| booking-service → payment-service | `POST /internal/v1/payments/{paymentId}/refunds` | Yes (`refundKey`) | 3 s | CB + retry via Saga | `MANUAL_REVIEW` after budget; booking stays REFUND_PENDING |
| booking-service → payment-service | `GET /internal/v1/payments/by-booking/{bookingId}/status` | Yes | 1 s | CB + bounded recovery poll | Read-only recovery/expiry check; no refund confirmation endpoint needed (`payment.refunded` event + status query) |
| payment-service → booking-service | `GET /internal/v1/bookings/{id}/payment-context` | Yes | 1.5 s | CB + 1 retry | Payment initiation returns 503/409; no payment created |
| payment-service → sandbox provider | Provider SDK/HTTP | Yes via idempotency key | 3 s connect 1 s | CB + bulkhead + reconciliation | `UNKNOWN`, never `FAILED` on timeout |

> Exact internal URL shapes are listed in [api-specification.md §10](api-specification.md#10-internal-inventory-show-and-booking-apis). Public API contract is in the same document.

### 3.2 Resilience4j baseline configuration

| Pattern | Baseline | Notes |
|---|---|---|
| TimeLimiter | 1–3 s by dependency (table above) | Always shorter than caller's request timeout so threads are not held |
| CircuitBreaker | Count-based sliding window 20 calls; failure rate ≥ 50%; slow-call threshold at timeout; open 15 s; 5 half-open calls | Separate instance per dependency; payment provider and inventory confirm have dedicated breakers |
| Retry | Max 1–2 immediate retries for idempotent read/claim/confirm; jittered exponential 100–500 ms | No blind retry on non-idempotent calls; jobs drive longer retry budgets |
| Bulkhead | Semaphore 20–40 concurrent calls per dependency (per pod) | Prevents one slow dependency from exhausting Tomcat threads |
| RateLimiter | Gateway route-level Redis token bucket; local fallback limiter | Limits: login 5/min/IP, register 10/min/IP, seat-lock 20/min/user, booking 30/min/user, payment 20/min/user, search 60/min/key, general 300/min/key (indicative, tunable) |

Critical paths never use a fallback that pretends success. Fallbacks are limited to safe reads (stale cache, reduced search results) or explicit `PENDING/UNKNOWN` states.

### 3.3 Asynchronous interactions

- Payment outcomes reach Booking via Kafka; Payment Service never calls Booking Service to change booking state.
- Notifications, search indexing and availability projections are consumers only; their failure cannot block booking or payment.
- `booking.created` is consumed by Payment Service for a short-lived context cache used only as an optimization; final authority is always a synchronous booking context read when initiating a payment.

---

## 4. Seat Inventory Concurrency Model (Most Critical)

### 4.1 Authority split

| Mechanism | Role | Can it alone decide booking? |
|---|---|---|
| Redis Lua lock keys | Fast contention filter; reduces DB load under bursts; holds owner/lockId with TTL | **No** |
| PostgreSQL row lock (`SELECT … FOR UPDATE`) | Serializes concurrent mutations on the same `show_seats` rows; deterministic seat order | Yes |
| PostgreSQL conditional `UPDATE` + state/owner/version checks | Validates and mutates all seat rows atomically in one transaction | Yes |
| `seat_allocations` partial unique index (`WHERE released_at IS NULL`) | Database-level guarantee: at most one active permanent allocation per show seat | Yes |
| DB expiry sweeper using database time | Releases only expired `LOCKED` rows that still match lockId/version | Yes |

### 4.2 Lock acquisition transaction (authoritative step)

Conceptual SQL (final SQL is in [database-design.md](database-design.md) and LLD):

1. `BEGIN` (READ COMMITTED).
2. Check idempotency `(owner_user_id, idempotency_key)`; return existing lock if same request hash.
3. Lock `inventory_shows` row `FOR UPDATE` and verify sellable, start time in future, not cancelled. This parent row is the canonical first lock for every seat-state transaction (acquire, confirm, release, expiry, release-seats), which serializes counter updates and prevents deadlocks; subsequent locks are always `show_seats` in ascending `seat_id`, then `seat_locks`, then `seat_allocations`.
4. `SELECT ... FROM show_seats WHERE show_id = :showId AND seat_id = ANY(:seatIds) ORDER BY seat_id FOR UPDATE`. Verify count equals requested count.
5. If any row is neither `AVAILABLE`/`RELEASED` nor an expired `LOCKED` row, `ROLLBACK` (after Redis compare-and-delete of this attempt's keys).
6. Insert `seat_locks` row (`lock_id`, owner, seat_ids snapshot, `expires_at = now() + ttl`, status `ACTIVE`) and update all rows to `LOCKED` with lockId/owner/expiry/version+1. For rows previously `LOCKED` but expired, mark their old `seat_locks` rows `EXPIRED` and emit audit rows.
7. Insert `inventory_events` rows and outbox `seat.locked`; `COMMIT`.

Because all requested rows are updated in one transaction, partial multi-seat locks are impossible.

### 4.3 Redis Lua contract

- Acquire: for each key `seat:lock:{showId}:{seatId}`, if `EXISTS` then abort with conflict list; otherwise `SET key lockId:ownerId PX ttlMs` (all in one script, so no partial key creation). The hash tag `{showId}` keeps the script on one Redis Cluster slot. TTL = DB TTL + 5 s margin; the value carries `lockId:ownerId` so cleanup can compare owner and lock.
- Release: `if GET(key) == lockId:ownerId then DEL(key) end` for each expected key, in one script. Never delete a key owned by another reservation.
- Redis lock key missing is normal after expiry/restart; DB validation still decides.
- Redis unavailable: fail closed for new lock acquisition (503 + Retry-After) by default. Config flag may allow DB-only acquisition only with a documented capacity assessment; correctness is preserved either way.

### 4.4 Expiry, race resolution and stale events

- Expiry compares `lock_expires_at <= now()` where `now()` is PostgreSQL time, not application-instance time.
- Release/expire update includes `WHERE lock_id = :expectedLockId AND version = :expectedVersion AND state = 'LOCKED'`. An old expiration work item can never release a newer reservation.
- Expiry worker uses `FOR UPDATE SKIP LOCKED` on due `seat_locks`, small batches, short transactions, and runs on multiple replicas without double processing. It still takes the `inventory_shows` parent row first (canonical lock order) and re-checks status/expiry.
- Confirm rejects any lock with `expires_at <= now()` even if the seat has not been taken. No grace period in baseline. After payment capture, a confirmation attempted only after expiry is never executed; it goes straight to the refund path.
- Confirm and expiry race: both acquire the same `seat_locks`/seat rows; whichever commits first wins. If expiry commits first, confirmation returns `LOCK_EXPIRED` (or is never attempted); if confirmation commits first, expiry's predicate `status='LOCKED'` fails and the seat stays `BOOKED`.

### 4.5 Database constraints that backstop application logic

- `UNIQUE (show_id, seat_id)` on `show_seats`: one inventory row per seat per show.
- `CHECK` constraint tying `state` to required/forbidden lock and booking columns.
- Partial unique index `uq_seat_allocations_active ON seat_allocations(show_seat_id) WHERE released_at IS NULL`: no two active permanent allocations for a seat.
- Conditional updates and `version` checks in every mutation; `@Version` in JPA is used as an additional optimistic guard, never as the only guard for seat allocation.

---

## 5. Booking & Payment Saga

### 5.1 Why orchestrated Saga for core booking, choreography elsewhere?

- **Orchestration (Booking Service):** the booking lifecycle has strict ordering, compensation and a single business owner. Keeping Saga state in `booking_sagas` makes stuck flows observable and recoverable.
- **Choreography (search, notifications, projections):** purely derived side effects that can lag or be retried independently.
- A Saga is **not** a distributed ACID transaction. Intermediate states (`PENDING`, `CONFIRMING_SEATS`, `REFUND_PENDING`) are visible and APIs expose them honestly.

### 5.2 Saga state machine (persisted in `booking_sagas`)

| State | Trigger | Action | Next state |
|---|---|---|---|
| `AWAITING_LOCK_CLAIM` | Booking row committed PENDING | Idempotent inventory `claim` | `AWAITING_PAYMENT` / `FAILED` (rejected) |
| `AWAITING_PAYMENT` | Claim OK | Wait for payment events | `PAYMENT_INITIATED` on `payment.initiated`; `CANCELLING` on PENDING cancel; `EXPIRING`/`EXPIRED` at expiry |
| `PAYMENT_INITIATED` | `payment.initiated` | Wait for outcome | `CONFIRMING_SEATS` on success; `RELEASING_SEATS` on definitive failure; `CANCELLING` on PENDING cancel; `EXPIRING`/`REFUNDING` at expiry |
| `CONFIRMING_SEATS` | `payment.success` / expiry check found SUCCEEDED | Idempotent inventory `confirm` | `COMPLETED` / `REFUNDING` |
| `RELEASING_SEATS` | `payment.failed` | Release lock idempotently | `FAILED` |
| `EXPIRING` | Expiry job / payment unknown at expiry | Query payment status; release lock | `EXPIRED` (no capture) / `REFUNDING` (captured) |
| `EXPIRED` | Strict expiry completed (booking `EXPIRED`) | — | `REFUNDING` on late captured `payment.success` |
| `REFUNDING` | Confirm failed, late capture, expiry-time capture | Idempotent refund via payment-service | `COMPENSATED` on `payment.refunded` (booking `REFUNDED`); retries → `MANUAL_REVIEW` |
| `FAILED` | Payment failed or claim rejected (booking `FAILED`) | — | `REFUNDING` on late captured `payment.success` |
| `COMPLETED` | Confirm OK + booking CONFIRMED | — | `CANCELLING` on accepted cancellation (`CONFIRMED → REFUND_PENDING`) |
| `CANCELLING` | Cancellation accepted: booking `REFUND_PENDING` (confirmed) or `CANCELLED` (pending) | Release lock/allocation; request full refund when captured | `CANCELLED_COMPLETE` (booking `REFUNDED` for confirmed cancel, or lock released for pending cancel) / `REFUNDING` on late captured payment for a cancelled booking / `MANUAL_REVIEW` |
| `CANCELLED_COMPLETE` | Cancellation finished | — | `REFUNDING` on late captured `payment.success` for a `CANCELLED` booking |
| `MANUAL_REVIEW` | Retry budget exhausted | Operator/runbook requeue | `REFUNDING` / `CANCELLING` |

State transitions use optimistic CAS on `booking_sagas` (`WHERE booking_id=? AND state=? AND version=?`). Only the winner performs the next external side effect. External commands are idempotent, so retries after crashes are safe.

### 5.3 Expiry worker (booking-service, every 15 s)

- Finds `bookings.status='PENDING'` with `expires_at <= now()` and saga state in `AWAITING_LOCK_CLAIM`, `AWAITING_PAYMENT` or `PAYMENT_INITIATED` using `FOR UPDATE SKIP LOCKED`.
- At `expires_at <= now()` it **never attempts seat confirmation**, even if payment succeeded. If saga is `PAYMENT_INITIATED` (or a paymentId is known), it may ask payment-service for payment status with a bounded, fail-conservative call:
  - `SUCCEEDED` → persist `PENDING → REFUND_PENDING` (CAS), saga → `REFUNDING`, emit `booking.expired` with `newStatus: REFUND_PENDING` + `notification.requested(REFUND_IN_PROGRESS)`; release lock and request full refund (`auto-refund:{bookingId}`).
  - `PENDING`/`UNKNOWN`/unavailable → proceed to strict expiration: CAS booking `PENDING → EXPIRED`, saga → `EXPIRING`, emit `booking.expired` (notification-service maps it to the `BOOKING_EXPIRED` email); then release lock/allocation via inventory idempotent command and finalize saga `EXPIRED`. No `notification.requested` is emitted for plain expiry.
- A `payment.success` arriving later for a non-PENDING booking (`EXPIRED`, `FAILED`, `CANCELLED`) always triggers compensation: booking CAS → `REFUND_PENDING` (no re-confirm, no second expiry/cancel event), saga → `REFUNDING`, refund requested; `payment.refunded` then moves booking `REFUND_PENDING → REFUNDED` and saga to `COMPENSATED` (or `CANCELLED_COMPLETE` for cancellation).

### 5.4 Recovery worker (booking-service, every 5–10 s)

- Polls `booking_sagas` where `state` is non-terminal and (`next_retry_at <= now()` or stale lease) using `FOR UPDATE SKIP LOCKED`.
- Acquires a lease (`lease_owner`, `lease_until`) and increments attempt count before remote calls.
- Dispatches idempotent step handlers for `AWAITING_LOCK_CLAIM`, `CONFIRMING_SEATS`, `RELEASING_SEATS`, `EXPIRING`, `REFUNDING`, `CANCELLING`.
- Retry policy: exponential backoff with jitter (5 s → 10 s → 30 s → 2 min → 10 min), max 8–10 attempts, then `MANUAL_REVIEW` + alert. `CONFIRMING_SEATS` after a payment capture has a stricter budget because seats/money are involved.
- Workers are safe across multiple booking-service pods by row-level leases and idempotent downstream endpoints.

### 5.5 Critical crash scenarios

| Crash point | State after restart | Recovery |
|---|---|---|
| After booking commit, before lock claim | PENDING, `AWAITING_LOCK_CLAIM` | Recovery retries claim; if lock expired/claim rejected → booking FAILED (`LOCK_EXPIRED`/`LOCK_REJECTED`) |
| After inventory confirmed seats, before booking marked CONFIRMED | Inventory `BOOKED` by bookingId; booking PENDING, `CONFIRMING_SEATS` | Recovery retries confirm → inventory returns idempotent CONFIRMED → booking marked CONFIRMED |
| After booking marked CONFIRMED, before Kafka publish | Outbox row exists in same DB tx | Outbox relay publishes; consumers dedupe |
| After refund succeeded at provider, before payment DB update | Payment refund `PROCESSING` | Refund reconciliation queries provider by idempotency key; updates refund and emits `payment.refunded` |
| After `payment.success`, before Kafka publish | Outbox row in payment DB | Relay publishes; booking orchestrator processes later |
| Expiry worker releases seats but crashes before marking EXPIRED | Booking PENDING; seats RELEASED (not bookable by old lock) | Expiry job reruns; inventory release is idempotent; payment success (if any) triggers refund |

---

## 6. Payment Architecture

### 6.1 Provider abstraction and sandbox

- `PaymentProviderPort` interface models `createIntent`, `queryPayment`, `refund`, `queryRefund`, `verifyWebhook`; the sandbox adapter simulates latency, declines, timeouts and signed webhooks, storing no card data.
- Provider idempotency keys: `pay:{paymentId}` for intent creation, `refund:{refundId}` for refunds. Retries reuse the same key.
- One payment aggregate per booking (`payments.booking_id` unique); each provider call attempt is recorded in `payment_attempts`.
- Client receives only `nextAction` for the sandbox; the client's “payment success” screen is never accepted as proof.

### 6.2 Payment state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : payment created / initiated
    PENDING --> SUCCEEDED : verified provider webhook or reconciliation
    PENDING --> FAILED : definitive provider decline
    PENDING --> UNKNOWN : timeout / ambiguous response
    UNKNOWN --> SUCCEEDED : reconciliation or late webhook
    UNKNOWN --> FAILED : reconciliation confirms failure
    FAILED --> SUCCEEDED : verified late capture correction (money really captured)
    SUCCEEDED --> REFUND_PENDING : refund requested and accepted/in-flight
    REFUND_PENDING --> REFUNDED : full refund succeeded
    REFUND_PENDING --> PARTIALLY_REFUNDED : partial refund succeeded
    REFUND_PENDING --> SUCCEEDED : refund definitively failed, nothing refunded
    PARTIALLY_REFUNDED --> REFUND_PENDING : new refund requested
    PARTIALLY_REFUNDED --> REFUNDED : remaining refund succeeded
    FAILED --> [*]
    REFUNDED --> [*]
```

> A payment timeout maps to `UNKNOWN`, never `FAILED`. `FAILED` requires a definitive provider decline, so Booking releases seats only on a definitive outcome. If a `FAILED`/`UNKNOWN` payment later settles (verified provider capture), payment may correct `FAILED → SUCCEEDED`, reconciliation emits `payment.success`, and Booking refunds because the booking is no longer confirmable (or expired/cancelled/failed).

### 6.3 Webhook processing

1. Public Gateway route to payment-service `POST /api/v1/payments/webhooks` (no JWT; signature is the authentication). Provider-specific path can be added; body must be processed from the raw request bytes.
2. Verify signature and timestamp tolerance (e.g. 5 min) using provider secret; invalid → 401 without state change.
3. **Phase 1 — durable receive:** insert `webhook_events` (`RECEIVED`, unique `(provider, provider_event_id)`); duplicate already `PROCESSED`/`IGNORED` → 200 without re-processing; commit before validating business data.
4. **Phase 2 — process:** lock the webhook row, validate event's payment/refund reference, amount, currency and booking linkage against the local row.
5. In one local tx: apply conditional payment/refund state transitions, insert outbox row (`payment.success`/`payment.failed`/`payment.refunded`), mark webhook `PROCESSED`. Unknown reference, amount mismatch or contradictory event is marked `IGNORED` with a sanitized reason, alerts, and still returns 200 `{received:true, ignored:true}`. Commit, then return 200.
6. If Phase 2 fails transiently, return 503 so the provider retries; `WebhookRetryWorker` also retries stored `RECEIVED`/`FAILED` webhook events. State guards make out-of-order events safe (e.g. a late `PENDING` after `SUCCEEDED` is ignored; a verified capture may correct `FAILED → SUCCEEDED`).

### 6.4 Refunds

- Refund request contains `paymentId`, `amount`, `reason`, `Idempotency-Key`. Payment Service locks the payment row, verifies captured amount minus already succeeded/pending refunds is sufficient, creates a `refunds` row keyed uniquely by idempotency key (payment moves to `REFUND_PENDING` when a refund is in flight), commits, and only then calls the provider; `payment.refunded` is emitted only when the provider confirms success. Internal Saga refunds are full-amount only; admin partial refunds are flagged `ADMIN_PARTIAL` (open approval item).
- `refunds` state: `REQUESTED → PROCESSING → SUCCEEDED | FAILED`, retries with same provider idempotency key; `FAILED` can be retried into a new attempt if policy allows, or escalated.
- Payment status updates (`REFUND_PENDING`, `PARTIALLY_REFUNDED`, `REFUNDED`) are derived from refund totals in the same transaction.
- Booking Service learns completion from `payment.refunded` (consumed via inbox) and/or reconciliation; it never assumes a refund succeeded just because the request was accepted.
- Automatic Saga refunds use a deterministic idempotency key such as `auto-refund:{bookingId}` (full amount). Manual/admin refunds use a caller-provided key and must be authorized as `ADMIN`.

### 6.5 Reconciliation

- Scheduled job queries provider for payments stuck in `PENDING` beyond a threshold (e.g. 2 min) and `UNKNOWN`, and for refunds in `PROCESSING` beyond threshold.
- Provider query is idempotent; results are applied through the same state-transition and outbox logic as webhooks.
- Metrics: age of oldest `UNKNOWN` payment, reconciliation correction count, mismatched amounts (alert, manual review).

---

## 7. Booking Lifecycle and Cancellation

- **Booking aggregate** stores snapshot fields (`show_id`, `show_start_at`, `lock_id`, `total_amount`, `currency`, `expires_at`) so it can validate cancellation and display history even if catalog changes.
- **Idempotency:** `bookings` has unique `(user_id, idempotency_key)` and `request_hash`. Replay with the same key+hash returns the existing booking (HTTP 200) regardless of current status; same key+different hash → 409 `IDEMPOTENCY_KEY_REUSED`; concurrent duplicate is resolved by the unique constraint and the loser returns the winner's record.
- **State changes:** all transitions are guarded (`WHERE id=? AND status=? AND version=?`), recorded in `booking_history` (from/to state, reason, actor, correlation ID, occurred_at). Invalid transitions return 409 `INVALID_STATE_TRANSITION`.
- **Cancellation:** owner or ADMIN. `PENDING` may be cancelled (`PENDING → CANCELLED`; lock release; if payment is already in flight or later captured, the captured payment triggers `CANCELLED → REFUND_PENDING` compensation and refund). `CONFIRMED` requires `now() < show_start_at - cutoff` (`CONFIRMED → REFUND_PENDING`). `REFUND_PENDING` returns 202 (refund in progress); `CANCELLED`/`REFUNDED` return 200 idempotently; `FAILED`/`EXPIRED` return 409 `INVALID_STATE`; past cutoff returns 422 `CANCELLATION_WINDOW_CLOSED`. Late-capture adjustments are automatic.
- **Cancellation Saga:** booking `CONFIRMED → REFUND_PENDING`, `booking.cancelled` emitted, seat allocation released via idempotent inventory command, refund requested via payment-service, `payment.refunded` arrives, booking `REFUND_PENDING → REFUNDED`, notification requested. Refund failure never re-books seats.
- **Booking queries:** list/detail served from `booking_db`; no Redis dependency for transactional status (optional cache must honor short TTL and invalidation on state change; baseline: no cache for booking status).

---

## 8. Search and Cache Architecture

### 8.1 Elasticsearch read models

| Index (alias) | Source events | Doc ID | Version | Main fields |
|---|---|---|---|---|
| `movies_v1` → `movies` | `movie.changed` | movieId | aggregate version | title, slug, genres[], languages[], duration, releaseDate, certificate, status, popularity |
| `theatres_v1` → `theatres` | `theatre.changed` | theatreId | aggregate version | name, city, locality, address, screens[] (names/formats), status |
| `shows_v1` → `shows` | `show.changed`, `seat.locked`, `seat.released` | showId | aggregate version (+ availability update timestamp) | movieId/title/genres/languages, theatreId/name, cityId/name, screenId, startTime, format, language, status, availableSeats (indicative), minPrice |

- Indexing is asynchronous and idempotent. `movie.changed`/`theatre.changed` events must include the denormalized snapshot needed by downstream indices or search-service must call source read APIs on first index; to keep search-service decoupled from sync call chains, the recommended event payload includes display fields (no PII).
- Show indexing needs movie/theatre display data. Search-service maintains local enrichment by consuming `movie.changed` and `theatre.changed` first; when a show event references an unseen movie/theatre, it fetches internal summaries with bounded retry via retry topics.
- Seat availability updates from `seat.locked`/`seat.released` are applied to the show document idempotently: events carry absolute `availableSeats` + monotonically increasing `availabilityVersion`, so the projection keeps the highest `availabilityVersion` (stale/out-of-order events are dropped). This projection is indicative only and never used for booking. A periodic reconciliation reads authoritative counts from inventory-service.
- Failures go to retry topics then DLQ. A full reindex builds `*_v2`, backfills from source APIs, verifies counts, swaps alias atomically. Old index kept for rollback window.

### 8.2 Cache-aside rules

- Services cache only their own data (movie-service caches movies it owns, etc.); search-service caches aggregate search responses.
- Key format: `<service>:<entity>:<version>:<id>` or query hash with index alias version; TTL 30 s–5 min with ±20% jitter.
- Stampede protection: in-process single-flight (Caffeine + `CompletableFuture`) and/or short Redis mutex for hot keys; probabilistically refresh before expiry; bounded concurrent cache-miss loads via bulkhead.
- Negative caching for misses (≤ 30 s). Never cache 5xx or partial data.
- Invalidation: after local commit, delete/version-bump key; cross-service caches rely on events (`movie.changed`, etc.) or bounded TTL. Cache failures are logged and bypassed (fail-open) with circuit breaker to protect the DB.
- No cache for seat states, lock validity, booking status in Saga, payment status, or refund eligibility.

---

## 9. Reliability, Outbox and Kafka Usage

- **Outbox schema** (in every producing database): `outbox_events(id, aggregate_type, aggregate_id, event_type, topic, event_key, schema_version, correlation_id, causation_id, payload JSONB, headers JSONB, status, attempts, next_attempt_at, created_at, published_at, last_error)`. Index `(status, next_attempt_at)`. `correlation_id` is mandatory; `causation_id` is null for root events and carries the triggering `eventId` for reaction events.
- **Relay:** per service, scheduled every 200–500 ms or triggered after commit; claims batch with `FOR UPDATE SKIP LOCKED`, sends synchronously via `KafkaTemplate.send(...).get(timeout)` (or async callbacks tracked), marks `PUBLISHED` only after broker ack. Failure updates attempts/next_attempt_at with backoff. Crash after broker ack before marking published → duplicate publish, tolerated by consumers.
- **Housekeeping:** published rows older than 7 days archived/purged; alert when `PENDING` count or oldest row age crosses threshold.
- **Inbox:** `processed_events(event_id UUID, consumer_group VARCHAR, processed_at, PRIMARY KEY(event_id, consumer_group))` inserted in the same local transaction as business changes; unique violation means duplicate → skip and ack. Business guards (state/version) remain mandatory.
- **Ack & retry:** manual/ack-after-commit; `@RetryableTopic` style retry topics with backoff, then `.dlq`; DLT consumer records metadata and alerts. Consumers must be idempotent before retrying. Detailed per-topic settings are in [kafka-event-design.md](kafka-event-design.md).
- **Ordering:** Kafka preserves order per partition per topic; events that change the same aggregate use aggregate/ordering ID as key. Cross-topic ordering is not guaranteed and business logic does not rely on it.
- **Exactly-once:** not assumed across databases/services. Effects are effectively-once via idempotency, conditional writes and dedupe. Kafka transactions are not used to span service databases.

---

## 10. Security Architecture

### 10.1 Authentication and tokens

- **Access token:** RS256 JWT, 15 min TTL, claims: `sub` (userId), `roles`, `iss`, `aud` (`bookmyshow-api`), `iat`, `exp`, `jti`, `token_version`. Gateway and services validate signature via user-service JWKS (cached at least 5 min, refreshed on unknown `kid`).
- **Refresh token:** opaque random 256-bit token, hashed SHA-256 in `user_db.refresh_tokens`, 7 days TTL, rotated on every refresh. Reuse of an already-rotated/revoked token revokes the entire token family and forces re-login. Logout revokes current token; admin/account lock increments `token_version` to invalidate all access tokens at next validation.
- **Password hashing:** Argon2id (memory 64 MB, iterations 3, parallelism 1) preferred; BCrypt cost ≥ 12 acceptable. Encoded hash includes algorithm parameters.
- **Gateway:** reactive filter validates token on protected routes, checks role requirements at coarse level, applies rate limits, strips hop-by-hop and identity-spoofing headers, sets `X-Correlation-Id`. Login/register/refresh and webhook routes are public. `/internal/**` is never routed publicly.
- **Downstream services:** Spring Security OAuth2 Resource Server validates JWT again; method-level `@PreAuthorize` and ownership checks in application services. User identity comes from `Authentication` claims, not `X-User-Id`.
- **Service-to-service:** OAuth2 client-credentials access tokens (2–5 min TTL, RS256, audience = target service, scope per operation) issued by `user-service` via the internal `POST /oauth2/token` endpoint (proposed; not routed publicly); callers authenticate with per-service client credentials from config/secret manager, cache tokens per target/scope, and target services validate issuer/signature/audience/scope. Network policies restrict internal endpoints; mTLS recommended for production. Static shared secrets are never committed.
- **Payment webhooks:** signature verification over raw payload using provider secret from secret manager, timestamp tolerance, event-ID dedupe, IP allowlist if provider publishes ranges; no JWT.
- **Roles:** `CUSTOMER` default on registration; `ADMIN` seeded/assigned operationally. Admin-only endpoints for movie/theatre/show creation, all refunds. No user can grant themselves roles through profile APIs.

### 10.2 Data protection and input validation

- DTOs are Java records with Jakarta Bean Validation; controllers never bind entities. Global `@RestControllerAdvice` returns a consistent error envelope with `code`, `message`, `correlationId`, `fieldErrors[]` without stack traces.
- Sensitive data (passwords, tokens, webhook secrets, full email/phone in logs) is never logged; mask emails/phones in logs and notifications audit payloads.
- SQL via JPA/parameterized queries only; no dynamic string concatenation; pagination/sort fields allowlisted.
- CORS restricted to known origins; security headers (`HSTS`, `X-Content-Type-Options`, etc.); HTTPS externally required.
- Flyway migrations run as a dedicated migration user; application runtime user has least privileges (no DDL).

---

## 11. Failure Handling Matrix (Detailed)

| Component / scenario | Detection | Automatic behavior | User-visible outcome | Recovery / ops |
|---|---|---|---|---|
| Inventory DB primary failover | Health checks, connection errors, CB opens | Writes fail fast; retry idempotent reads where safe; Saga retries | 503 for new locks; pending bookings continue via recovery | Managed PG failover; verify seats via allocations; replay stuck Sagas |
| Row-lock deadlock / serialization error | SQLState 40P01/40001 | Transaction rollback; bounded retry of whole idempotent command | Transient retry; then 409/503 | Deterministic seat ordering minimizes deadlocks; alert on rate |
| Redis lock outage | Timeouts/connection errors | New locks fail closed 503; confirm/release/expiry use DB only | Temporary inability to hold new seats; paid bookings with valid DB locks can still confirm (verify Redis not required for confirm) | Restore Redis; keys repopulate opportunistically or stay DB-only until healthy |
| Redis lock loss/restart | Missing keys; DB shows active locks | A new request may acquire Redis but DB rejects; Redis keys released on DB failure | 409 for genuinely held seats | No data loss; audit logs show conflicts |
| Kafka outage | Producer timeouts, outbox backlog | Relay retries; APIs continue; consumer lag grows | Booking still works if sync steps fine; payment outcomes delayed → PENDING longer; notifications delayed | Restore broker; monitor outbox age; scale consumers; no manual publish |
| Consumer processing failure | Offset not committed, retry topic count | Delayed retries; then DLQ | Derived feature delayed; core booking unaffected except `payment.*`/`booking.*` consumed by Saga (retry critical) | Fix cause, replay DLQ; idempotent handlers |
| Duplicate event | Inbox conflict / state guard | Skipped, offset committed | No duplicate notification/transition | Monitor duplicate rate |
| Payment provider slow/down | Timeouts, CB open | Payment `UNKNOWN`, reconciliation; new payments fail fast 503 | Payment pending; booking expires and refunds when resolved | Provider status page; reconciliation job; manual review |
| Webhook flood/forged | Signature failure, rate anomaly | 401; rate limit at gateway; alerts | Attacker gets no state change | Block source, rotate secret if needed |
| Booking service pod crash | Kubernetes restart; lease expiry | Recovery worker on another pod resumes Saga | Brief delay; status APIs show PENDING/REFUND_PENDING | Alerts for stuck states |
| Inventory confirm succeeds but response lost | Caller timeout | Recovery retries confirm; idempotent response by bookingId | Eventually CONFIRMED (if within retry time) | Alert on confirm timeout rate |
| Notification provider failure | Send errors, row `FAILED`/attempt exhaustion, alerts | Sender worker retries in DB with backoff; booking/payment unaffected | Ticket/refund email delayed | Ops resend procedure; Kafka `notification.requested`/lifecycle DLQ replay only for consumer-side failures |
| Search cluster down | Query errors, CB | Cached recent results if safe; otherwise 503 for search only | Browsing/search degraded; existing show links and booking work | Recover ES; reindex if needed |
| Cache stampede | Latency/DB QPS spike | Single-flight, rate limits, CB | Slower responses | Warm cache; scale DB replicas |
| Show activation failure | Show remains DRAFT; retries exhausted alert | Admin sees DRAFT; activation job retries | Show not publicly visible/sellable | Fix dependency, retry activation; no partial inventory exposed |
| Outbox publisher crash | Rows remain PENDING; duplicate possible after ack | Another relay instance picks up; consumers dedupe | Delayed events only | Monitor oldest pending age |

---

## 12. Scalability and Capacity Plan

### 12.1 Load scenarios and design response

1. **10,000 concurrent users browsing and booking**
   - Gateway and all services stateless → HPA on CPU/RPS/latency.
   - Catalog reads absorbed by Redis cache and read replicas; search from Elasticsearch.
   - Inventory write path protected by Redis lock filter; only requests passing Redis hit PostgreSQL row locks; lock transactions are tiny and indexed.
   - Kafka partitions: 12 for booking/payment topics, 24 for seat/notification, 6 for catalog topics (adjust after load tests). Consumer instances ≤ partitions.
   - Per-user rate limits prevent scripted hoarding of seats.

2. **100,000 users searching a popular movie**
   - search-service scaled separately; hot query responses cached 15–30 s with jitter and single-flight.
   - Elasticsearch sized with replicas; filters use keyword fields; no deep `from` pagination beyond 10k (use `search_after`).
   - Static assets via CDN; catalog reads cached in movie/show services.
   - Search degradation is isolated from inventory/booking by bulkheads and separate pods.

3. **High contention on one popular show**
   - Redis Lua rejects losing requests before DB; users receive 409 with conflicting seats quickly.
   - DB uses short transactions, deterministic row order, partial/covering indexes, no remote calls inside transactions.
   - Hikari pools per inventory pod are sized to protect DB; `lock_timeout`/`statement_timeout` on seat transactions prevent pile-ups.
   - Optional future enhancement: virtual waiting room / queue tokens (out of scope, noted as a scale lever).
   - Hot partition risk on seat events avoided by keying `seat.*` by `lockId`; search availability uses LWW reconciliation.

4. **DB connection exhaustion**
   - Hikari max pool per pod (e.g. inventory 15–20, others 10) × max replicas ≤ DB `max_connections` minus admin headroom; PgBouncer transaction pooling where compatible (no session-level prepared statements assumptions).
   - Separate read/write pools for catalog services; primary-only for inventory/booking/payment.
   - Timeouts, leak detection, bulkheads, and load shedding at Gateway.

5. **Redis bottlenecks**
   - `redis-locks`, `redis-cache`, and rate-limit Redis separated; cluster mode with hash tags for multi-key lock script (per-show slot).
   - One round trip per lock acquisition; pipelined compare-delete on release; local in-process cache for ultra-hot read-only catalog items (very short TTL) if needed.

### 12.2 Data growth and partitioning

- `inventory_events`, `outbox_events`, `webhook_events`, `notification` attempts and `booking_history` grow fastest. Retention/archival strategy: outbox purge after 7 days, webhook events 90 days, inventory events 90–180 days (or monthly partitions), booking history retained with bookings.
- Partitioning candidates at scale: `bookings` and `booking_history` by `created_at` month; `inventory_events` by `occurred_at` month; `notifications` by `created_at` month. Do not partition before metrics justify it; migrations must remain compatible with Flyway.
- UUIDv7 (time-ordered) or DB-generated UUIDs may be used for identifiers to improve index locality; UUIDv4 is acceptable for MVP. IDs exposed in URLs are non-sequential and never trusted for authorization.

---

## 13. Architectural Decision Records (Summary)

Full ADR index and rationale: [architecture-decisions/README.md](architecture-decisions/README.md).

| ADR | Decision | Main trade-off |
|---|---|---|
| ADR-001 | Database per service; no shared schema | More operational overhead; independent scaling and ownership |
| ADR-002 | PostgreSQL is seat authority; Redis is a pre-check filter | Slightly more DB load on Redis outage; strong correctness |
| ADR-003 | Orchestrated Saga in booking-service for booking/payment; choreography for derived side effects | Orchestrator is more complex; centralized visibility and recovery |
| ADR-004 | Transactional Outbox + at-least-once Kafka + idempotent consumers | Duplicate events possible; no XA/2PC |
| ADR-005 | Elasticsearch as asynchronous derived read model | Eventual search; rebuildable and isolated |
| ADR-006 | JWT validated at Gateway and downstream; service tokens for internal calls | More validation work; zero-trust and independent services |
| ADR-007 | Strict no-confirm-after-expiry with automatic refund | Some legitimate late payments are refunded; strongest double-booking safety |
| ADR-008 | Booking Service owns Saga state; Payment Service owns money state | Two state machines to reconcile; clear ownership |

---

## 14. Risks Requiring Attention

| ID | Risk / trade-off | Severity | Likelihood | Mitigation | Decision needed? |
|---|---|---|---|---|---|
| R1 | Lock expires while provider payment succeeds (slow user/provider/webhook lag) → auto-refund | High (CX) | Medium | Strict expiry per requirements; TTL tuned (5 min); provider intent expiry; expiry checks payment status first; metrics on late captures. Optional short grace window would require business approval. | **Yes** — confirm strict policy or approve grace |
| R2 | Redis outage makes seat locking unavailable (fail-closed) | Medium (availability) | Medium | Multi-AZ Redis with replicas; fast failover; DB sweeper; runbook; optional DB-only degraded mode behind flag | Confirm fail-closed default |
| R3 | Saga stuck / dual-write inconsistency between inventory and booking | High | Medium | Persisted Saga + leases + idempotent confirm/release + recovery worker + alerts + manual review | No (design) |
| R4 | Refund provider failures leave customers waiting | High | Medium | Persistent `REFUND_PENDING`, retries, reconciliation, `MANUAL_REVIEW`, alerting, admin endpoints | No (design) |
| R5 | Kafka consumer lag on `payment.*` delays confirmation | Medium | Medium | Adequate partitions, dedicated listener concurrency, lag alerts, synchronous expiry status check to payment-service | No |
| R6 | Hot Redis cluster slot for one show's multi-seat Lua script | Medium | Medium | Redis cluster sized; fast rejection path; shard by showId; load test; consider queue at extreme scale | Monitor after load test |
| R7 | Payment webhook security/replay | High | Low–Medium | Signature verification, timestamp tolerance, event-ID dedupe, amount/reference validation, rate limiting, secret rotation | No |
| R8 | Internal service auth complexity (client-credentials infrastructure) | Medium | Medium | Use Spring Security OAuth2 resource server; optionally short-lived signed service JWTs; mTLS in production | Confirm auth infra choice |
| R9 | Dual-write show creation ↔ inventory init | Medium | Low | Idempotent init, DRAFT state, activation retries, no visibility until PUBLISHED | No |
| R10 | Event payload coupling for search indexing | Medium | Medium | Versioned envelope + schemaVersion, include display snapshot, versioned indices, reindex tooling | No |
| R11 | Operational complexity of 10 services + 4 data technologies | Medium | High | Local Docker Compose, K8s manifests, centralized config, dashboards, runbooks, phased delivery | No |
| R12 | Policy gaps: refund fee, partial cancellation, seat release after show start, reschedule | Medium | Medium | Defaults documented; reject out-of-policy transitions; revisit before Phase 5 | **Yes** — confirm MVP policies |
| R13 | Money rounding/refund totals | Medium | Low | `NUMERIC(12,2)`, single currency per booking, row-lock payment for refunds, sum checks, reconciliation | No |
| R14 | Abuse: scripted seat hoarding / payment card testing | Medium | Medium | Per-user rate limits, max seats per lock, lock TTL, account lockout, sandbox provider limits, webhook rate limit | No |

---

## 15. Open Decisions for Approval

1. **Seat-lock TTL and strict expiry (R1):** approve 5-minute TTL, max 10 seats, strict rejection after expiry with automatic refund, or request a short confirmation grace period with business justification.
2. **Redis lock outage behavior (R2):** approve fail-closed for new locks (default), or allow a DB-only degraded mode.
3. **Cancellation/refund policy (R12):** approve 2-hour cutoff before show start and full refund in MVP; confirm whether convenience fees/partial refunds are in scope.
4. **Internal authentication:** approve OAuth2 client-credentials service tokens (plus mTLS in production) versus a lighter signed service-token approach for the local project.
5. **Show creation UX:** approve `POST /shows` returning 201 when published or 202 with `DRAFT` while inventory initialization is retried.
6. **Supplemental Kafka topics:** approve adding `booking.failed`, `payment.refunded`, `movie.changed`, `theatre.changed`, `show.changed` beyond the ten required topics.
7. **Architecture approval gate:** on approval, begin Phase 2 (Maven parent, Docker Compose, infrastructure, API Gateway) without changing these boundaries unless a new ADR is accepted.
