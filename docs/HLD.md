# High-Level Design (HLD) — BookMyShow Microservices Backend

| Field | Value |
|---|---|
| Status | **Proposed — awaiting architecture approval** |
| Version | 1.0 |
| Date | 2026-12-17 |
| Scope | Architecture and design documentation only. No Java implementation in this phase. |
| Source requirements | `agent.md` (repository file titled `AGENTS.md`) |

**Related documents:** [architecture.md](architecture.md) · [LLD.md](LLD.md) · [database-design.md](database-design.md) · [kafka-event-design.md](kafka-event-design.md) · [api-specification.md](api-specification.md) · [sequence-diagrams.md](sequence-diagrams.md) · [Architecture Decision Records](architecture-decisions/README.md)

---

## 1. Purpose and Scope

This document defines the high-level architecture of a production-style movie ticket booking platform similar to BookMyShow. The system lets customers discover movies and theatres, view shows and seat layouts, temporarily lock seats, pay through a sandbox provider, receive confirmed tickets, cancel bookings and obtain refunds. Administrators manage movies, theatres, screens, seat layouts, shows and pricing.

**Primary engineering objective:** guarantee that the same seat for the same show can never be confirmed for two bookings, even under concurrent requests, retries, Redis failures, payment timeouts and service crashes.

### 1.1 In scope (design)

- Ten independently deployable Spring Boot services plus an API Gateway.
- Database-per-service ownership on PostgreSQL, Redis for coordination/caching, Elasticsearch for search, Apache Kafka for asynchronous events.
- Booking and payment Saga with explicit compensation and recovery.
- Security, resilience, observability, scalability and failure-handling design.
- API contracts, event contracts, schemas and Flyway migration scripts.

### 1.2 Out of scope (this phase and/or MVP)

- Java source code, Maven modules, Docker/Kubernetes manifests and tests (Phase 2+ after approval).
- Real-money payment integration. Only a sandbox/simulated provider is used.
- Seat-level dynamic pricing engines, loyalty points, food ordering, recommendations and multi-tenant support.
- Analytics platform implementation. It appears only as an optional downstream consumer group.

### 1.3 Assumptions

- Traffic is mostly read-heavy browsing with bursty write contention on newly released shows.
- All timestamps are stored and compared in UTC (`TIMESTAMPTZ`); database server time is the authority for expiry decisions.
- One booking is for one show and one seat lock. A seat lock may contain 1–10 seats (configurable hard limit).
- A payment is associated with exactly one booking. Multiple payment attempts are recorded under one payment.
- Default currency is INR, stored as ISO-4217 `CHAR(3)` and always paired with `NUMERIC(12,2)` amounts.
- Default seat-lock TTL is 5 minutes (configurable, e.g. 300 s). Booking expiry equals lock expiry.
- Cancellation is allowed only up to 120 minutes before show start (configurable policy; full refund in MVP).
- Services run on a private network behind the API Gateway. Public clients reach only the Gateway.

---

## 2. Architecture Overview

### 2.1 System context

```mermaid
flowchart LR
    Customer([Customer])
    Admin([Admin])
    Provider[Sandbox Payment Provider]

    subgraph Platform[BookMyShow Backend Platform]
        GW[API Gateway]
        SVC[Domain Microservices]
        DATA[(PostgreSQL per service / Redis / Elasticsearch)]
        BUS[(Apache Kafka)]
    end

    Customer -->|HTTPS REST / JWT| GW
    Admin -->|HTTPS REST / JWT| GW
    GW -->|REST + service token| SVC
    SVC --> DATA
    SVC <-->|events via outbox| BUS
    Provider -->|signed webhook| GW
    GW -->|/api/v1/payments/webhooks| SVC
    SVC -->|sandbox payment API| Provider
    SVC -->|email sandbox (SMS optional)| Customer
```

### 2.2 Container architecture

The canonical detailed architecture diagram is in [architecture.md §2](architecture.md#2-system-architecture). At a glance:

```mermaid
flowchart TB
    Client[Web / Mobile Client] --> GW[API Gateway<br/>Spring Cloud Gateway]
    Admin[Admin Portal] --> GW

    GW --> US[user-service]
    GW --> MS[movie-service]
    GW --> TS[theatre-service]
    GW --> SS[show-service]
    GW --> SES[search-service]
    GW --> IS[inventory-service]
    GW --> BS[booking-service]
    GW --> PS[payment-service]
    GW --> NS[notification-service]

    US --> UDB[(user_db)]
    MS --> MDB[(movie_db)]
    TS --> TDB[(theatre_db)]
    SS --> SDB[(show_db)]
    IS --> IDB[(inventory_db)]
    BS --> BDB[(booking_db)]
    PS --> PDB[(payment_db)]
    NS --> NDB[(notification_db)]

    SES --> ES[(Elasticsearch)]
    GW --> RC[(Redis: rate-limit/cache)]
    MS --> RC
    TS --> RC
    SS --> RC
    SES --> RC
    IS --> RL[(Redis: seat-lock coordination)]
    IS --> IDB

    BS <-->|sync internal REST| IS
    BS <-->|sync internal REST| PS
    SS -->|sync internal REST| MS
    SS -->|sync internal REST| TS
    SS -->|sync internal REST| IS
    PS -->|sync internal REST| BS
    GW -->|JWKS| US

    US -.-> K[(Kafka)]
    MS -.-> K
    TS -.-> K
    SS -.-> K
    IS -.-> K
    BS -.-> K
    PS -.-> K
    NS -.-> K
    K -.-> SES
    K -.-> NS
    K -.-> BS
    K -.-> PS
    K -.-> IS
```

> Diagram convention: solid arrows are synchronous calls; dashed arrows are asynchronous event flows. A service never reads another service's database. The full producer/consumer matrix is in [kafka-event-design.md](kafka-event-design.md).

---

## 3. Service Catalog and Boundaries

| Service | Core responsibility | Owns (system of record) | Synchronous exposure | Asynchronous role |
|---|---|---|---|---|
| **api-gateway** | Edge routing, JWT validation, coarse RBAC, rate limiting, CORS, correlation ID | No business data | Public `/api/v1/**` | None (rate-limit Redis only) |
| **user-service** | Registration, login, token issuance/rotation, profile, account status, roles | `user_db` (users, roles, refresh tokens) | Public user APIs; JWKS | None required in MVP |
| **movie-service** | Movie catalog metadata, genres, languages | `movie_db` | Public movie read APIs; admin writes | Produces `movie.changed` |
| **theatre-service** | Cities, theatres, screens, versioned seat layouts | `theatre_db` | Public theatre read APIs; admin writes; internal layout API | Produces `theatre.changed` |
| **show-service** | Show scheduling, pricing, show lifecycle, inventory initialization orchestration | `show_db` | Public show APIs; admin writes | Produces `show.changed` |
| **search-service** | Movie/theatre/show search, filters, sorting, pagination; read-optimized search | Elasticsearch indices (derived, rebuildable) | Public search APIs | Consumes catalog, show and seat availability events |
| **inventory-service** | Show seat inventory, temporary locks, atomic confirmation, release, expiry, permanent allocations | `inventory_db` + Redis lock coordination | Public seat/seat-lock APIs; internal claim/confirm/release APIs | Produces `seat.locked`, `seat.released` |
| **booking-service** | Booking lifecycle, idempotency, **booking/payment Saga orchestrator**, cancellation | `booking_db` | Public booking APIs | Produces `booking.*`, `notification.requested`; consumes `payment.*` |
| **payment-service** | Payment initiation, sandbox provider calls, webhook verification, refunds, reconciliation | `payment_db` | Public payment APIs; signed provider webhook | Produces `payment.initiated/success/failed/refunded`; consumes `booking.created` |
| **notification-service** | Email dispatch in MVP (SMS channel defined but disabled by config), ticket/QR generation, notification retries | `notification_db` | None public | Consumes `booking.confirmed/cancelled/expired`, `notification.requested` |

### 3.1 Why these boundaries?

- **Theatre vs Show vs Inventory:** A theatre owns the reusable physical layout (screen + seats). A show owns *when* a movie plays and *what it costs*. Inventory owns *how many seats remain for that specific show* and the hot, write-heavy locking state. Mixing these would create a single highly contended catalog database.
- **Inventory is isolated:** it has the strictest concurrency requirements and its own scaling/connection-pool profile. It exposes idempotent commands (`claim`, `confirm`, `release`) to the Saga orchestrator.
- **Search is a separate read model:** Elasticsearch is derived and rebuildable. It never makes booking decisions. Search downtime degrades discovery, not correctness.
- **Booking vs Payment:** Payment talks to an external provider and is subject to unknown outcomes; Booking owns the Saga state and decides whether to confirm or compensate. Neither writes the other's tables.
- **Notification is fully asynchronous:** notification failure or outage must never roll back a paid booking or block confirmation.

---

## 4. Communication Model

### 4.1 Synchronous (REST)

Used when the caller needs an immediate answer to proceed: validation, quote, claiming/confirming/releasing seats, fetching payment context, starting a payment, or reading a catalog entity.

Rules:
- All calls use explicit connect/read timeouts, Resilience4j TimeLimiter/CircuitBreaker/Bulkhead, and retries **only for idempotent operations**.
- Internal endpoints live under `/internal/v1/**`, are not routable through the public Gateway, and require a service-to-service credential (OAuth2 client-credentials JWT with audience scoping; mTLS recommended in production).
- Critical writes never return fake success when a dependency is unavailable. They return an explicit failure, or a persisted pending state that a worker completes later.
- `Idempotency-Key` (or a server-derived idempotency key for Saga commands) is mandatory on all state-changing operations that may be retried.

### 4.2 Asynchronous (Kafka)

Used for facts and side effects that do not need to block the user request: payment outcomes, search indexing, notifications, cache invalidation, audit and integration.

Rules:
- Producers write business state and an outbox row in the same local database transaction. A separate relay publishes to Kafka. No publishing inside business transactions.
- Delivery is **at-least-once**. Every consumer is idempotent through a `processed_events` inbox and/or business unique constraints/state guards.
- Consumers acknowledge only after durable local commit.
- Retry topics provide delayed retries; exhausted messages go to a Dead Letter Topic with alerting and replay tooling.
- Kafka is not treated as a database and does not provide exactly-once effects across external databases.

### 4.3 Key synchronous dependency matrix

| Caller → Callee | Operation | Criticality | Timeout | Retry | Failure behavior |
|---|---|---|---|---|---|
| show-service → movie-service | Validate movie active | High (control plane) | 1 s | 2× idempotent | Show stays `DRAFT`; admin retry |
| show-service → theatre-service | Fetch screen + layout snapshot | High (control plane) | 2 s | 2× idempotent | Show stays `DRAFT`; admin retry |
| show-service → inventory-service | Initialize show seats (idempotent PUT) | High | 3 s | 3× idempotent | Show stays `DRAFT`; activation worker retries |
| booking-service → inventory-service | Validate/claim lock, confirm seats, release seats | **Critical** | 2 s | Claim/confirm/release idempotent; bounded retry | Payment success with failed confirm ⇒ refund path; never confirm without inventory |
| booking-service → payment-service | (Internal) refund/compensation | **Critical** | 3 s | Idempotent by refund key | Saga retries; `MANUAL_REVIEW` after threshold |
| payment-service → booking-service | Payment context lookup | **Critical** | 1.5 s | Safe read retry | Payment initiation returns 503; no payment created |
| gateway → user-service | JWKS (cached), register/login | High | 2 s | Safe reads cached; login no blind retry | 503 with Retry-After |

---

## 5. Data Ownership and Consistency

| Service | PostgreSQL database | Redis usage | Other store |
|---|---|---|---|
| user-service | `user_db` | Optional login rate-limit counters | — |
| movie-service | `movie_db` | Read cache (movie details) | — |
| theatre-service | `theatre_db` | Read cache (theatre/screen layout) | — |
| show-service | `show_db` | Read cache (show details/availability summary) | — |
| inventory-service | `inventory_db` | **Seat-lock keys** (separate Redis deployment) | — |
| booking-service | `booking_db` | Optional idempotency response cache (DB remains authority) | — |
| payment-service | `payment_db` | Optional booking payment-context cache | — |
| notification-service | `notification_db` | Optional dedupe/throttle counters | — |
| search-service | None (derived) | Search result cache | Elasticsearch indices |

Rules:
- **No cross-service foreign keys and no shared tables.** External IDs (e.g. `booking_id` in inventory) are opaque UUIDs.
- Each service owns its schema and evolves it only through its own Flyway migrations.
- Redis is never the system of record for seats, bookings, payments or money.
- Elasticsearch is never the source of truth for seats. Search availability is an indicative projection only.

### 5.1 Consistency guarantees

| Flow | Guarantee | Mechanism |
|---|---|---|
| Seat lock / confirm / release | **Strong (linearizable for a seat row)** | PostgreSQL row locks + conditional updates + state/version checks + unique constraints; Redis only a fast rejection filter |
| No duplicate confirmed seat allocation | **Strong** | Atomic multi-seat update in one DB transaction + partial unique index on active `seat_allocations` |
| Booking ↔ inventory state | Eventual with reconciliation; never two confirmed bookings for one seat | Booking Saga with idempotent commands, persisted saga state, recovery workers, compensation |
| Payment ↔ booking | Eventual; payment success alone never confirms a booking | Webhook verification + payment state machine + booking orchestrator + strict lock expiry check at confirm |
| Kafka side effects | At-least-once delivery, effectively-once processing | Transactional outbox + inbox dedupe + idempotent state transitions |
| Search / caches | Eventual (bounded by event lag and TTL) | Versioned idempotent indexing; cache-aside with invalidation and TTL |
| Cross-service money totals | Numeric exact; eventual reconciliation | `NUMERIC(12,2)`, never float; payment reconciliation job |

---

## 6. Core Flows (Summary)

Detailed Mermaid sequence diagrams are in [sequence-diagrams.md](sequence-diagrams.md).

### 6.1 Authentication and authorization

1. Client registers or logs in via Gateway → user-service.
2. user-service verifies Argon2id/BCrypt hash, issues a short-lived RS256 access token (15 min) and rotating refresh token (7 days). Refresh tokens are stored hashed in `user_db`; reuse revokes the token family.
3. Gateway validates JWT signature (cached JWKS), `iss`, `aud`, `exp`, and required role, then routes the request. Downstream services also validate the JWT as resource servers (zero-trust) and derive user identity from token claims, never from forged headers.
4. Public routes: register, login, refresh, movie/theatre/show reads, search, signed payment webhook. Protected customer routes: locks, bookings, payments, cancel, profile. Admin routes: catalog/theatre/show writes, refunds.
5. Gateway injects `X-Correlation-Id` (or preserves a valid client UUID) and strips client-supplied identity headers. Internal endpoints are not exposed through the Gateway and require service tokens.

### 6.2 Discovery and search

- Admin writes to movie/theatre/show services commit locally with an outbox event (`movie.changed`, `theatre.changed`, `show.changed`).
- search-service consumes these events in aggregate order and upserts Elasticsearch documents using external versioning. A `reindex` operation rebuilds indices from source service APIs without downtime using aliases.
- Discovery queries hit search-service. Seat availability is always fetched from inventory-service (`GET /shows/{id}/seats`) because search indexes are eventually consistent.

### 6.3 Seat locking (strong consistency)

1. Customer selects seats and calls `POST /api/v1/seat-locks` with an `Idempotency-Key`.
2. inventory-service checks idempotency. A Redis Lua script atomically tries to reserve all requested seat keys (`seat:lock:{showId}:{seatId}`, value `lockId:ownerId`, TTL = remaining DB lock TTL + 5 s), failing immediately if any key exists. This is a contention filter, not a correctness authority; Redis failure rejects new locks with 503 (fail-closed).
3. inventory-service opens a PostgreSQL transaction, locks the `inventory_shows` parent row and then the requested `show_seats` rows in deterministic `seat_id` order (`FOR UPDATE`), checks lockability using **database time**, and either updates **all** rows to `LOCKED` with the new `lock_id` or rolls back **all** of them.
4. On success it inserts a `seat_locks` row, an `inventory_events` audit row and a `seat.locked` outbox row; it returns `lockId`, `expiresAt`, seat details, total amount and currency.
5. Expiry is driven by a DB sweeper that releases rows only when `state = LOCKED`, `lock_expires_at <= now()`, the lock owner matches and the version is unchanged. Redis TTL alone never frees a seat in the database.

### 6.4 Booking and payment Saga

The Booking Service is the **Saga orchestrator**; inventory and payment are participants.

1. Client calls `POST /api/v1/bookings` with `showId`, `seatIds`, `lockId` and `Idempotency-Key`.
2. Booking validates the lock quote with inventory (read-only), persists `PENDING` booking + seats + Saga state + outbox `booking.created`, then issues an idempotent `claim` command binding the lock to `bookingId`. The booking response includes amount, currency and `expiresAt` (same as the lock expiry).
3. Client calls `POST /api/v1/payments` with `bookingId`, payment method token and idempotency key. Payment verifies booking context with booking-service, creates `PENDING` payment and starts the sandbox provider flow with `expiresAt` set to booking expiry.
4. Provider sends a signed webhook to payment-service. Payment verifies signature, deduplicates the webhook, transitions state, and emits `payment.success`, `payment.failed`, or keeps `UNKNOWN` on timeout.
5. On `payment.success`, Booking orchestrator:
   - rolls booking into `PENDING → CONFIRMING_SEATS` (persisted, compare-and-set),
   - calls inventory `confirm`, which atomically re-verifies ownership, **unexpired lock** (database time), and seats still `LOCKED` by this lock, then changes them to `BOOKED` and inserts active `seat_allocations`,
   - marks booking `CONFIRMED`, appends history, emits `booking.confirmed` (notification-service maps this directly to the confirmation email; no `notification.requested` is emitted for confirmation),
   - if confirmation is rejected (expired/conflict), transitions to `REFUND_PENDING` and runs the refund compensation; payment success never directly books a seat.
6. On `payment.failed` (definitive), Booking runs the Saga release step: it idempotently releases the lock, marks the booking `FAILED`, emits `booking.failed`, and emits `notification.requested(PAYMENT_FAILED)`. If the release call fails transiently, the recovery worker retries the same idempotent release; TTL expiry is the DB backstop.
7. On payment timeout/unknown, Booking stays `PENDING`. At expiry it marks `EXPIRED`, releases the lock, and emits `booking.expired` (never attempting seat confirmation at/after expiry). If payment status at expiry shows `SUCCEEDED`, or a late successful payment arrives afterwards, Booking becomes `REFUND_PENDING → REFUNDED` with a `REFUND_IN_PROGRESS`/`REFUND_COMPLETED` notification; seats are never confirmed after expiry.
8. Cancellation: a `PENDING` booking transitions to `CANCELLED`, emits `booking.cancelled`, and releases the lock. A `CONFIRMED` booking (`POST /bookings/{id}/cancel`) checks `now() < showStartAt - 2h`, transitions to `REFUND_PENDING`, emits `booking.cancelled`, releases the permanent allocation, and requests a full refund. On refund success, booking becomes `REFUNDED`. A captured payment that arrives after cancellation triggers `CANCELLED → REFUND_PENDING` compensation and refund.

The full state machines and recovery rules are in [LLD.md](LLD.md); diagrams are in [sequence-diagrams.md](sequence-diagrams.md).

---

## 7. Event-Driven Backbone

- Apache Kafka topics include the ten required topics plus minimal supplemental topics for catalog indexing and refund/failure outcomes. Full schemas, keys, partitions, consumer groups, retry and retention policies are in [kafka-event-design.md](kafka-event-design.md).
- Every event envelope contains: `eventId`, `eventType`, `schemaVersion`, `occurredAt`, `aggregateType`, `aggregateId`, `correlationId`, `causationId`, `producer`, and `payload`.
- Partition keys: `bookingId` for booking/payment events (ordering per booking), `lockId` for seat lock events (ordering per lock, avoids hot-show partition), aggregate IDs for catalog events (`movieId`, `theatreId`, `showId`), and `recipientUserId` for notifications.
- Every producer uses the **Transactional Outbox**. Every consumer uses an inbox/dedupe mechanism and business guards. Retries use retry topics then DLQ.

---

## 8. Redis Architecture

Two logically and physically separate deployments:

| Deployment | Purpose | Eviction / durability | Failure behavior |
|---|---|---|---|
| `redis-locks` | Seat lock keys, atomic Lua acquire/release | `noeviction`-style policy, AOF everysec allowed but never required for correctness | New seat locks fail closed (503 `DEPENDENCY_UNAVAILABLE` with Retry-After) by default; DB expiry sweeper still works; confirm/release continue from DB |
| `redis-cache` | Read caches, search cache, gateway rate-limit counters | `allkeys-lru` for cache; rate-limit keys TTL | Caches fail open to PostgreSQL/source with circuit breakers and request collapsing; gateway applies conservative local fallback limit for auth routes |

- Lock key: `seat:lock:{showId}:{seatId}`, value = `lockId:ownerId`, TTL = remaining DB TTL + 5 s margin; multi-seat acquisition uses one Lua script over all keys (hash-tagged to the same slot) that sets all keys only if none exist.
- Release uses compare-and-delete Lua (verify `lockId` + owner before `DEL`), never an unconditional delete.
- Cache-aside with TTL + jitter (30 s–5 min depending on entity), negative caching, single-flight/stampede protection, and version-prefixed keys invalidated by events or version bumps.
- No permanent booking decision is read from Redis.

---

## 9. Search Architecture

- Elasticsearch indices: `movies_v1` (alias `movies`), `theatres_v1` (alias `theatres`), `shows_v1` (alias `shows`). Documents are denormalized for discovery: movie title/genres/languages, theatre/city/amenities, show movie+theatre+city+date with indicative availability.
- Updates flow asynchronously from service outboxes via Kafka (`movie.changed`, `theatre.changed`, `show.changed`). search-service upserts using aggregate version/external versioning so stale retries cannot overwrite newer state.
- Search failures go to retry topics/DLQ; indices can be rebuilt without downtime via new versioned index + alias swap and full reindex from source APIs.
- Pagination: `from/size` capped at 10,000; deep paging uses `search_after`. Filters: city, genre, language, date, format, theatre. Sorting: relevance, release date, popularity, show time.

---

## 10. Resilience and Failure Handling (Summary)

| Failure | Impact | Handling |
|---|---|---|
| Redis locks down/restarted | Fast-path lock checks unavailable | Fail closed for new locks; DB state and sweeper remain authoritative; confirm/release operate from PostgreSQL; no double booking |
| Redis cache down | Higher DB latency | Circuit breaker; fail open to DB; bounded rate to protect DB |
| Kafka unavailable | Events delayed | Outbox accumulates durably; APIs continue; relay retries; alerts on outbox age/backlog |
| Consumer crash / lag | Delayed side effects | Durable offsets, retry topics, horizontal consumers up to partition count, lag alerts |
| Poison message | Repeated consumer failure | Retry topic backoff → DLQ with metadata; replay after fix; idempotent handlers |
| Payment provider timeout | Outcome unknown | Payment `UNKNOWN`; idempotent re-query/reconciliation; never assume failure; no booking confirm without verified success |
| Duplicate/out-of-order webhook | Risk of double credit | Signature verification, unique provider event ID, state machine guards, timestamp/sequence checks |
| Inventory timeout during confirm | Booking outcome uncertain | Saga persists `CONFIRMING_SEATS`; retries idempotent confirm; inventory returns prior result for same bookingId |
| Booking service crash mid-Saga | Stuck PENDING | Persisted `booking_sagas` + scheduled recovery worker with lease/lock; idempotent retries; `MANUAL_REVIEW` on exhaustion |
| Refund failure | Customer owed money | `REFUND_PENDING` persists; retry with idempotency; manual review after threshold; seats already released but booking not marked REFUNDED |
| Expiry vs payment success race | Late payment for released seats | Strict expiry check in inventory; booking state CAS; late success always routed to refund |
| Show activation failure | Show not sellable | Show remains `DRAFT`; activation worker retries idempotent inventory init; only `PUBLISHED` shows are exposed and indexed |
| Clock skew across pods | Incorrect expiry | Expiry comparisons use PostgreSQL `now()`; Redis TTL has safety margin; no app-node clock used for seat decisions |

---

## 11. Security Summary

- OAuth2-style JWT access tokens (RS256) issued by user-service, short-lived; rotating opaque refresh tokens stored as SHA-256 hashes with reuse detection.
- RBAC roles: `CUSTOMER`, `ADMIN`. Method-level authorization in services; ownership checks for bookings, payments, locks, profile.
- API Gateway validates tokens, strips spoofed identity headers, applies route-specific rate limits (Redis token bucket; stricter on login/register/seat-locks/payments).
- Zero-trust internal calls: services validate JWTs as OAuth2 resource servers; internal endpoints require client-credentials service tokens (audience-scoped, short TTL) and are blocked at the Gateway/network policy. mTLS recommended in production.
- Payment webhooks: HMAC/RSA signature verification, timestamp tolerance, replay protection via unique provider event ID, no trust in client-reported payment status.
- Secrets via environment/Kubernetes Secret/Vault — never committed. Passwords Argon2id (preferred) or BCrypt; logs mask tokens, emails, phone numbers, card-like data. No PAN/card data stored; sandbox tokenization only.
- HTTPS everywhere externally; TLS internally recommended. Validation with Jakarta Bean Validation; consistent error envelope; no stack traces/PII in responses.

---

## 12. Scalability and Performance

Design targets are **load-testing scenarios**, not guarantees:

| Scenario | Architectural response |
|---|---|
| 10,000 concurrent users browsing/booking | Stateless gateway/services with HPA; read replicas and Redis caches for catalog; inventory DB primary sized for lock writes; Redis fast rejection reduces DB contention; Kafka partitions sized for consumer parallelism |
| 100,000 users searching a popular movie | Search-service scaled independently against Elasticsearch; Redis search cache for hot queries with jitter/single-flight; rate limits; CDN for static movie assets |
| High contention on one popular show | Redis Lua rejects losing contenders in memory; only winners hit DB; DB updates use short transactions, deterministic row order and covering indexes; per-user/route rate limits; failed requests return 409/429 early |
| Kafka lag | Partition count sized for peak; consumers horizontally scaled; batch/async indexing; alerting on lag and outbox age; retry topic isolation so poison messages don't block partitions |
| DB connection exhaustion | Small bounded HikariCP pools per pod, connection budget per service, timeouts, bulkheads, PgBouncer where appropriate; read/write pool separation for catalog services |
| Redis bottleneck | Separate lock/cache/rate-limit deployments; cluster mode; one Lua call per lock; local cache for read-mostly catalog within short TTL; fail-safe behavior |

Additional tactics: keyset pagination, covering/partial indexes, N+1 elimination, `FOR UPDATE SKIP LOCKED` batch jobs, archival/partitioning for high-volume tables (`inventory_events`, `outbox_events`, `webhook_events`, `bookings`), and no long-running transactions.

---

## 13. Observability

- Spring Boot Actuator + Micrometer → Prometheus → Grafana; OpenTelemetry traces → Jaeger; structured JSON logs with correlation ID, trace/span IDs, service name and no secrets/PII.
- Key metrics: HTTP latency/error rate/RPS, seat-lock conflict rate, lock acquisition duration, DB row-lock waits/deadlocks, lock expiry/release counts, booking confirmation rate, Saga state counts and stuck durations, payment failure/unknown rate, refund backlog, Kafka consumer lag/retry/DLQ counts, outbox pending count and oldest age, Hikari pool saturation, Redis latency/errors, search indexing lag.
- Alerts: outbox backlog > threshold/age; DLQ depth > 0; Saga `MANUAL_REVIEW`/stuck > threshold; payment `UNKNOWN` older than SLA; seat confirm failure spike; inventory DB deadlocks/lock timeouts; Redis lock outage.

---

## 14. Key Architectural Risks

| ID | Risk | Severity | Mitigation / Decision needed |
|---|---|---|---|
| R1 | Payment succeeds after seat lock expiry → paid-but-unconfirmed | High | Strict expiry + automatic refund Saga; tune TTL; provider intent expires at booking expiry; reconciliation. Business may approve a short confirmation grace window (not in baseline; needs approval). |
| R2 | Redis lock lost/restarted → temporary over-admission | High | DB is authoritative; Redis only filter; fail closed on Redis outage; Lua ownership checks; DB sweeper; concurrency tests in later phase. |
| R3 | Saga gets stuck between inventory confirm and booking update | High | Persisted Saga state machine, idempotent confirm returning prior result by bookingId, recovery worker, manual-review queue. |
| R4 | Hot show partition in Kafka if keyed by showId | Medium | Seat events keyed by lockId, show events by showId; search projection LWW + periodic reconcile; monitor lag. |
| R5 | Dual-write between show creation and inventory init | Medium | Idempotent sync init + `DRAFT` state + retry worker; only `PUBLISHED` shows exposed. |
| R6 | Payment webhook spoofing/replay/out-of-order | High | Signature verification, timestamp tolerance, unique provider event ID, state machine, server-side reconciliation; never trust client success. |
| R7 | Sync chain latency/failure (show activation, booking→inventory) | Medium | Timeouts, CBs, bounded retries, bulkheads; async long-running saga steps; no unbounded blocking. |
| R8 | Refund failure after cancellation | High | Persistent `REFUND_PENDING`, idempotent retries, `MANUAL_REVIEW`, alerting; booking never marked REFUNDED without payment confirmation. |
| R9 | Redis cache stampede / cold start | Medium | TTL jitter, single-flight, request collapsing, rate limits, cache warming for high-demand shows; fail-open with DB protection. |
| R10 | Overloaded monolith-like database if boundaries slip | High | Enforce DB-per-service in review/CI (no cross-database datasources, no shared entities); separate schemas/credentials per service. |
| R11 | Business policy ambiguities (refund fees, partial cancellation, seat release after show start) | Medium | Defaults documented; confirm policies before Phase 4/5. |
| R12 | Clock skew / stale reads | Medium | DB time for expiry, primary reads for transactional flows, UTC everywhere. |

Open decisions requiring approval are listed in [architecture.md §15](architecture.md#15-open-decisions-for-approval).

---

## 15. Approval Gate

Per `agent.md` §32 and Phase 1, **no service implementation starts until this architecture is approved**. On approval, implementation proceeds in phases: Maven parent + infrastructure → User/Movie/Theatre/Show → Inventory concurrency core → Booking → Payment → Kafka/Outbox/Saga → Elasticsearch/cache/resilience → tests/Docker/K8s/observability.

**Requested approval:** confirm service boundaries, DB ownership, Redis+PostgreSQL seat-lock strategy, orchestrated Saga in booking-service, event topology, and the default policies (5-minute lock TTL, max 10 seats, 2-hour cancellation cutoff, full refund in MVP, strict no-grace confirmation). After approval, flag R1's grace-window policy if a different business rule is desired.
