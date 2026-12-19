# Mermaid Diagrams — Architecture, Booking, Seat Locking and Payment Saga

> Status: Proposed. All diagrams are design contracts for Phase 2+ implementation. If implementation differs, update the diagram in the same change.

Contents:
1. [System architecture](#1-system-architecture)
2. [Seat locking and expiry](#2-seat-locking)
3. [Booking creation](#3-booking-creation)
4. [Payment Saga — success path](#4-payment-saga--success-path)
5. [Payment Saga — failure and compensation paths](#5-payment-saga--failure-and-compensation-paths)
6. [Cancellation and refund](#6-cancellation-and-refund)
7. [Saga state overview](#7-booking-saga-state-overview)

---

## 1. System architecture

```mermaid
flowchart TB
    subgraph Clients
        WEB[Web / Mobile SPA]
        ADM[Admin Portal]
        PAY[Sandbox Payment Provider]
    end

    subgraph Edge[Edge Layer]
        LB[Ingress / Load Balancer<br/>TLS termination]
        GW[api-gateway<br/>Spring Cloud Gateway<br/>JWT validation · RBAC · rate limit<br/>correlation ID · routing]
    end

    subgraph Services[Domain Microservices]
        US[user-service]
        MS[movie-service]
        TS[theatre-service]
        SS[show-service]
        SES[search-service]
        IS[inventory-service<br/>seat locking authority]
        BS[booking-service<br/>Saga orchestrator]
        PS[payment-service]
        NS[notification-service]
    end

    subgraph Pg[PostgreSQL — one database per service]
        UDB[(user_db)]
        MDB[(movie_db)]
        TDB[(theatre_db)]
        SDB[(show_db)]
        IDB[(inventory_db)]
        BDB[(booking_db)]
        PDB[(payment_db)]
        NDB[(notification_db)]
    end

    subgraph Stores[Redis / Search]
        RL[(redis-locks<br/>seat lock keys)]
        RC[(redis-cache<br/>catalog + search cache<br/>gateway rate limits)]
        ES[(Elasticsearch<br/>movies · theatres · shows)]
    end

    subgraph KafkaBus[Kafka + Outbox]
        K[(Apache Kafka)]
        OUT[Per-service outbox tables + relay]
    end

    OBS[Prometheus · Grafana · Jaeger · central logs]

    WEB --> LB --> GW
    ADM --> LB
    PAY -->|signed webhook| LB

    GW --> US
    GW --> MS
    GW --> TS
    GW --> SS
    GW --> SES
    GW --> IS
    GW --> BS
    GW --> PS
    GW -->|webhooks route| PS

    GW -.->|rate limit| RC
    GW -.->|cached JWKS| US

    US --> UDB
    MS --> MDB
    TS --> TDB
    SS --> SDB
    IS --> IDB
    BS --> BDB
    PS --> PDB
    NS --> NDB

    MS -.-> RC
    TS -.-> RC
    SS -.-> RC
    SES -.-> RC
    SES --> ES
    IS --> RL

    SS -->|validate movie| MS
    SS -->|screen + layout snapshot| TS
    SS -->|idempotent inventory init| IS
    BS -->|lock validate/claim/confirm/release| IS
    BS -->|refund compensation| PS
    PS -->|payment context| BS
    PS -->|provider API| PAY

    US -.->|outbox when needed| OUT
    MS -.-> OUT
    TS -.-> OUT
    SS -.-> OUT
    IS -.-> OUT
    BS -.-> OUT
    PS -.-> OUT
    OUT --> K

    K -.->|movie/theatre/show changed · seat events| SES
    K -.->|payment outcomes · refunded| BS
    K -.->|booking.created context cache| PS
    K -.->|booking confirmed/cancelled/expired · notification.requested| NS

    NS -->|email sandbox (SMS schema-supported, disabled in MVP)| WEB

    Services -.-> OBS
    GW -.-> OBS
```

**Boundary rules:** only the Gateway is publicly reachable; only the owning service touches its database; Redis locks are coordination (never final authority); `inventory_db` is the authority for seat allocation; Elasticsearch is a rebuildable read model.

---

## 2. Seat locking

### 2.1 Acquire a multi-seat lock

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant GW as API Gateway
    participant IS as inventory-service
    participant R as Redis (redis-locks)
    participant DB as PostgreSQL (inventory_db)
    participant K as Kafka

    C->>GW: POST /api/v1/seat-locks<br/>showId, seatIds[], Idempotency-Key
    GW->>GW: Validate JWT, role, rate limit, correlation ID
    GW->>IS: Forward + X-User-Id, X-Correlation-Id

    IS->>DB: Lookup seat_locks by (owner_user_id, idempotency_key)
    alt Idempotent replay
        DB-->>IS: Existing lock (same request hash)
        IS-->>GW: 200/201 original lock response
    else New request
        IS->>DB: Load inventory show + validate sellable/start time + seats exist + limit ≤ 10
        IS->>IS: Generate lockId, expiresAt = DB now() + TTL (5 min)
        IS->>R: EVAL acquire script<br/>all keys seat:lock:{showId}:{seatId}<br/>set value lockId:ownerId with PX = remaining DB TTL + 5 s, only if none exist
        alt Any seat key already held
            R-->>IS: Conflict list (no keys written by this script)
            IS-->>GW: 409 SEAT_UNAVAILABLE + conflictingSeatIds
        else All keys acquired
            R-->>IS: OK
            IS->>DB: BEGIN
            IS->>DB: SELECT inventory_shows WHERE show_id=? FOR UPDATE (canonical parent lock)
            IS->>DB: SELECT show_seats WHERE show_id=? AND seat_id IN (?)<br/>ORDER BY seat_id FOR UPDATE
            IS->>DB: Validate every seat is lockable:<br/>AVAILABLE/RELEASED or LOCKED with lock_expires_at <= now()
            alt Any seat unavailable
                IS->>DB: ROLLBACK
                IS->>R: EVAL release script (CAS delete lockId:ownerId) for acquired keys
                IS-->>GW: 409 SEAT_UNAVAILABLE + conflictingSeatIds
            else All lockable
                IS->>DB: Mark any expired LOCKED holders/seat_locks rows EXPIRED
                IS->>DB: UPDATE show_seats SET state=LOCKED, lock_id, lock_owner_id,<br/>lock_expires_at, version=version+1 (only still-lockable rows)
                IS->>DB: INSERT seat_locks(ACTIVE), inventory_events(SEAT_LOCKED/LOCK_CLAIMED audit)<br/>UPDATE inventory_shows available_seats - n, availability_version+1<br/>INSERT outbox(seat.locked)
                IS->>DB: COMMIT
                IS-->>GW: 201 lockId, expiresAt, seats[], totalAmount, currency
                Note over IS,K: Outbox relay publishes seat.locked after commit
                Note over IS,R: If DB commit failed, compare-and-delete Redis keys.
            end
        end
    end
    GW-->>C: Response
```

**Invariants**
- Redis TTL is set to the remaining DB lock TTL + 5 s margin (value `lockId:ownerId`). DB time decides expiry; a lagging Redis key can only make the fast filter reject slightly longer, never cause a double lock.
- If Redis is unavailable, new lock requests fail closed with `503 DEPENDENCY_UNAVAILABLE` + `Retry-After`. Confirm/release/expiry still work from PostgreSQL; the DB expiry worker is authoritative.
- Every inventory transaction follows the canonical row-lock order: `inventory_shows` (`FOR UPDATE`) → `show_seats` in ascending `seat_id` (`FOR UPDATE`) → `seat_locks` → `seat_allocations`, and either locks all requested seats or none.

### 2.2 Release by owner or expiry sweeper

```mermaid
sequenceDiagram
    autonumber
    participant U as Owner / Expiry Worker
    participant IS as inventory-service
    participant DB as PostgreSQL (inventory_db)
    participant R as Redis (redis-locks)
    participant K as Kafka

    alt Owner releases: DELETE /api/v1/seat-locks/{lockId}
        U->>IS: DELETE /seat-locks/{lockId} (JWT user)
        IS->>DB: BEGIN
        IS->>DB: Lock inventory_shows FOR UPDATE → show_seats ORDER BY seat_id FOR UPDATE → seat_locks FOR UPDATE
        IS->>DB: Verify owner and that no booking claims the lock; seats still held by lockId
        IS->>DB: UPDATE show_seats → RELEASED, clear lock fields, version+1<br/>only WHERE lock_id=:lockId AND state='LOCKED'
        IS->>DB: seat_locks → RELEASED (or EXPIRED if past expires_at), inventory_events,<br/>UPDATE inventory_shows available_seats/counter, outbox(seat.released)
        IS->>DB: COMMIT
        IS->>R: EVAL compare-and-delete(lockId:ownerId)
        IS-->>U: 204 No Content (idempotent if already RELEASED/EXPIRED)
    else Expiry worker (every 5–10 s, multiple replicas safe)
        loop Batch of due seat_locks (status ACTIVE/CLAIMED and expires_at <= now())
            IS->>DB: BEGIN
            IS->>DB: Lock inventory_shows FOR UPDATE → show_seats ORDER BY seat_id FOR UPDATE → seat_locks FOR UPDATE
            IS->>DB: Re-check lock status IN (ACTIVE, CLAIMED) and expires_at <= now() (DB time)
            IS->>DB: UPDATE show_seats SET state='RELEASED' WHERE state='LOCKED' AND lock_id=:lockId<br/>clear lock fields, version+1
            IS->>DB: seat_locks → EXPIRED; inventory_shows.available_seats + n, availability_version+1;<br/>insert inventory_events + outbox(seat.released reason=LOCK_EXPIRED)
            IS->>DB: COMMIT
            IS->>R: EVAL compare-and-delete(lockId:ownerId) — TTL is the backstop
            Note over IS,K: seat.released carries eventId + absolute counts/availabilityVersion. An old worker cannot release a newer lock because DB checks lock_id, status and version.
        end
    end
```

### 2.3 Confirm seats (called only by Booking Saga)

```mermaid
sequenceDiagram
    autonumber
    participant BS as booking-service (Saga)
    participant IS as inventory-service
    participant DB as PostgreSQL (inventory_db)

    BS->>IS: POST /internal/v1/seat-locks/{lockId}/confirm<br/>bookingId, userId, seatIds[] (Idempotency-Key: confirm:{bookingId})
    IS->>DB: BEGIN
    IS->>DB: Lock inventory_shows FOR UPDATE → show_seats ORDER BY seat_id FOR UPDATE → seat_locks FOR UPDATE
    alt Lock already CONFIRMED for same bookingId
        DB-->>IS: Prior confirmation result
        IS->>DB: COMMIT
        IS-->>BS: 200 CONFIRMED (idempotent replay, alreadyConfirmed=true)
    else Lock expired (expires_at <= DB now()) or not owned/claimed by this booking
        IS->>DB: ROLLBACK
        IS-->>BS: 410 LOCK_EXPIRED / 409 LOCK_NOT_OWNED / LOCK_NOT_CLAIMED / LOCK_STATE_INVALID
    else Valid CLAIMED lock with expires_at > DB now()
        IS->>DB: Verify every seat: state='LOCKED', lock_id, lock_owner_id, lock_expires_at > now(); count = seat_count
        alt Any seat mismatch
            IS->>DB: ROLLBACK
            IS-->>BS: 409 SEAT_NOT_HELD
        else All held
            IS->>DB: UPDATE show_seats SET state='BOOKED', booking_id=?,<br/>clear lock fields, version=version+1
            IS->>DB: INSERT seat_allocations (active rows; partial unique index prevents duplicates)
            IS->>DB: seat_locks → CONFIRMED; inventory_events(SEAT_BOOKED) per seat; no outbox event (availability unchanged)
            IS->>DB: COMMIT
            IS-->>BS: 200 CONFIRMED with seat allocation summary
            IS->>Redis: compare-and-delete lock keys (post-commit, best effort)
        end
    end
```

> **Critical rule:** confirmation is rejected if `lock_expires_at <= now()` (database time), even if no one else has taken the seat. A late payment is refunded, not confirmed. If the response is lost, Saga retries and receives the idempotent `CONFIRMED` result.

---

## 3. Booking creation

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant GW as API Gateway
    participant BS as booking-service
    participant IS as inventory-service
    participant BDB as booking_db
    participant K as Kafka

    C->>GW: POST /api/v1/bookings<br/>showId, seatIds[], lockId, Idempotency-Key
    GW->>BS: Forward with JWT + X-Correlation-Id
    BS->>BDB: Lookup booking by (user_id, idempotency_key)
    alt Existing booking
        BDB-->>BS: Same request hash → return existing booking
        BS-->>C: 200 existing booking (or 409 if hash differs)
    else New
        BS->>IS: GET /internal/v1/seat-locks/{lockId}/quote?showId=&seatIds=<br/>read-only validation + authoritative amount
        alt Lock invalid / expired / not owner
            IS-->>BS: 404/409/410
            BS-->>C: 404/409/410 (no booking created)
        else Valid quote
            IS-->>BS: seats[], totalAmount, currency, expiresAt, showStartAt
            BS->>BDB: BEGIN
            BS->>BDB: INSERT bookings(PENDING, lock_id, amount, currency, expires_at, version=0)<br/>INSERT booking_seats(price snapshot)<br/>INSERT booking_history(CREATED)<br/>INSERT booking_sagas(AWAITING_LOCK_CLAIM, expires_at)<br/>INSERT outbox(booking.created)
            BS->>BDB: COMMIT
            BS->>IS: POST /internal/v1/seat-locks/{lockId}/claim<br/>{bookingId, showId, seatIds} (idempotent)
            alt Claim succeeds
                IS-->>BS: 200 CLAIMED, expiresAt
                BS->>BDB: UPDATE bookings SET lock_claimed=true WHERE id=? AND status=PENDING<br/>UPDATE booking_sagas SET state=AWAITING_PAYMENT
                BS-->>C: 201 bookingId, status=PENDING, amount, currency,<br/>expiresAt, paymentAction=INITIATE_PAYMENT
            else Claim fails (lock expired/not owned)
                IS-->>BS: 409/410
                BS->>BDB: BEGIN; PENDING → FAILED (CAS; failure_code=LOCK_EXPIRED/LOCK_REJECTED)<br/>history + saga → FAILED + outbox(booking.failed); COMMIT
                BS-->>C: 409/410 LOCK_NOT_FOUND / LOCK_NOT_OWNED / LOCK_EXPIRED / LOCK_ALREADY_CLAIMED
            end
            Note over BS,K: If BS crashes after persisting PENDING but before claim,<br/>recovery worker finds AWAITING_LOCK_CLAIM, retries claim idempotently,<br/>or marks the booking FAILED when the lock is no longer claimable.
            Note over BS,IS: booking.created is published by outbox relay after commit.
        end
    end
```

---

## 4. Payment Saga — success path

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant GW as API Gateway
    participant PS as payment-service
    participant SP as Sandbox Provider
    participant PDB as payment_db
    participant K as Kafka
    participant BS as booking-service (Saga)
    participant IS as inventory-service
    participant NS as notification-service

    Note over C,BS: Booking is PENDING, lock CLAIMED, expiresAt = show lock expiry.

    C->>GW: POST /api/v1/payments<br/>{bookingId, paymentMethodToken, idempotencyKey}
    GW->>PS: Forward user identity + correlation ID
    PS->>BS: GET /internal/v1/bookings/{id}/payment-context (service token)
    BS-->>PS: userId, status=PENDING, amount, currency, expiresAt, show summary
    PS->>PS: Verify caller owns booking, status PENDING, not expired, amount matches
    PS->>PDB: BEGIN; INSERT payments(PENDING, idempotency_key unique);<br/>INSERT payment_attempts; outbox(payment.initiated); COMMIT
    PS->>SP: Create payment intent<br/>amount, currency, ref=paymentId, idempotencyKey, expiresAt
    SP-->>PS: providerRef, status=PENDING, nextAction (sandbox confirmation token/URL)
    PS->>PDB: Persist providerRef; payments remains PENDING
    PS-->>C: 202 paymentId, status=PENDING, nextAction
    Note over PS,K: payment.initiated emitted after commit (key=bookingId)

    C->>SP: Complete sandbox payment (out-of-band)
    SP-->>PS: POST /api/v1/payments/webhooks<br/>signed event (eventId, providerRef, status=CAPTURED, amount)
    PS->>PS: Verify signature + timestamp; validate amount, currency, providerRef
    PS->>PDB: BEGIN; INSERT webhook_events(provider_event_id unique);<br/>lock payment row; state PENDING/UNKNOWN → SUCCEEDED;<br/>outbox(payment.success); COMMIT
    PS-->>SP: 200 OK (ack only after durable commit)
    Note over PS,K: payment.success (key=bookingId) published by relay

    K->>BS: Consume payment.success (consumer group booking-saga)
    BS->>BS: Verify inbox(eventId), paymentId↔bookingId, amount/currency
    BS->>BS: CAS saga: PAYMENT_INITIATED → CONFIRMING_SEATS (persist before remote call)
    BS->>IS: POST /internal/v1/seat-locks/{lockId}/confirm<br/>{bookingId, userId, idempotencyKey=confirm:{bookingId}}
    alt Seats confirmed (lock still valid)
        IS-->>BS: 200 CONFIRMED
        BS->>BS: Local tx: booking PENDING → CONFIRMED (CAS on version/status),<br/>history, outbox(booking.confirmed), saga → COMPLETED
        BS-->>BS: Commit + ack Kafka offset after commit
        K->>NS: Consume booking.confirmed
        NS->>NS: Dedupe by eventId; persist notification intent row (EMAIL, template BOOKING_CONFIRMED); commit + ack
        NS->>NS: Sender worker renders template and sends confirmation email (ticket/QR) with retries
        NS-->>C: Booking confirmation email
    else Lock expired / conflict
        IS-->>BS: 410 LOCK_EXPIRED / 409 SEAT_NOT_HELD
        BS->>BS: Tx: booking PENDING → REFUND_PENDING, saga → REFUNDING,<br/>outbox(booking.expired newStatus=REFUND_PENDING), outbox(notification.requested REFUND_IN_PROGRESS)
        BS->>IS: POST /internal/v1/seat-locks/{lockId}/release (reasonCode=CONFIRMATION_REJECTED, idempotent no-op if already expired)
        BS->>PS: POST /internal/v1/payments/{paymentId}/refunds<br/>{amount, reasonCode=CONFIRMATION_REJECTED, idempotencyKey=auto-refund:{bookingId}}
        PS->>SP: Create idempotent provider refund
        SP-->>PS: Refund succeeded
        PS->>PDB: refund SUCCEEDED; payment REFUNDED; outbox(payment.refunded)
        K->>BS: Consume payment.refunded
        BS->>BS: booking REFUND_PENDING → REFUNDED; saga REFUNDING → COMPENSATED;<br/>outbox(notification.requested REFUND_COMPLETED)
        K->>NS: notification.requested → REFUND_IN_PROGRESS / REFUND_COMPLETED emails
    end
    Note over BS,NS: A lost inventory confirm response is retried; inventory returns the same CONFIRMED result for the same bookingId. Kafka duplicates are absorbed by inbox + state guards.
```

---

## 5. Payment Saga — failure and compensation paths

```mermaid
sequenceDiagram
    autonumber
    participant SP as Sandbox Provider
    participant PS as payment-service
    participant K as Kafka
    participant BS as booking-service (Saga)
    participant IS as inventory-service
    participant NS as notification-service

    alt Definitive payment failure (payment.failed)
        SP-->>PS: Signed webhook status=DECLINED (definitive)
        PS->>PS: payment PENDING/UNKNOWN → FAILED; outbox(payment.failed)
        K->>BS: payment.failed
        BS->>BS: Tx: saga → RELEASING_SEATS (booking stays PENDING); commit
        BS->>IS: POST /internal/v1/seat-locks/{lockId}/release<br/>{userId, bookingId, reasonCode=BOOKING_FAILED} (idempotent)
        IS-->>BS: 200 status=RELEASED or EXPIRED, alreadyReleased
        BS->>BS: Tx: booking PENDING → FAILED (CAS); saga → FAILED;<br/>outbox(booking.failed) + outbox(notification.requested PAYMENT_FAILED)
        BS-->>BS: Commit + ack (if release call fails transiently, recovery retries same release)
    else Unknown outcome / provider timeout
        SP--xPS: Timeout / 5xx / no response
        PS->>PS: payment → UNKNOWN; attempt → UNKNOWN (never mark FAILED)
        PS->>PS: Reconciliation job queries provider by idempotencyKey/providerRef with backoff
        BS->>BS: Booking stays PENDING until expiresAt
        SP-->>PS: Later signed webhook CAPTURED
        PS->>PS: Verify, UNKNOWN → SUCCEEDED; outbox(payment.success)
        K->>BS: payment.success (late)
        alt Booking still PENDING and now() < expiresAt
            BS->>IS: POST /internal/v1/seat-locks/{lockId}/confirm (idempotent)
            IS-->>BS: 200 CONFIRMED (or 410 LOCK_EXPIRED if lock already expired)
            BS->>BS: 200 → booking CONFIRMED; 410 → booking REFUND_PENDING + refund path
        else Booking already EXPIRED / FAILED / CANCELLED, or PENDING past expiresAt
            BS->>BS: Never call confirm. Tx: booking → REFUND_PENDING, saga → REFUNDING;<br/>outbox(notification.requested REFUND_IN_PROGRESS); no second booking.expired/cancelled/failed
            BS->>IS: POST /internal/v1/seat-locks/{lockId}/release (idempotent no-op if already released/expired)
            BS->>PS: POST /internal/v1/payments/{paymentId}/refunds<br/>(idempotencyKey=auto-refund:{bookingId})
            PS->>PS: refund SUCCEEDED; payment → REFUNDED; outbox(payment.refunded)
            K->>BS: payment.refunded
            BS->>BS: booking REFUND_PENDING → REFUNDED; saga → COMPENSATED;<br/>outbox(notification.requested REFUND_COMPLETED)
        end
    else Expiry worker before payment resolution
        BS->>BS: Tx: booking PENDING and expiresAt <= now() and no captured payment known<br/>PENDING → EXPIRED, saga → EXPIRING, outbox(booking.expired)
        BS->>IS: POST /internal/v1/seat-locks/{lockId}/release<br/>{userId, bookingId, reasonCode=BOOKING_EXPIRED} (idempotent)
        IS-->>BS: 200 status=RELEASED or EXPIRED
        BS->>BS: Tx: saga EXPIRING → EXPIRED; ack. notification-service consumes booking.expired<br/>as BOOKING_EXPIRED email (no notification.requested for plain expiry)
        Note over BS: If payment succeeds later, the late-capture branch above applies: always refund, never confirm.
        Note over BS: If the status lookup at expiry reports SUCCEEDED, expiry emits booking.expired(newStatus=REFUND_PENDING),<br/>notification.requested(REFUND_IN_PROGRESS), saga → REFUNDING, releases the lock and requests the full refund.
    else Refund API keeps failing
        BS->>PS: retry refund with same idempotencyKey (backoff, max attempts)
        BS->>BS: After max attempts: saga → MANUAL_REVIEW, booking remains REFUND_PENDING; alert + runbook
    else Crash during CONFIRMING_SEATS
        BS->>BS: Recovery worker finds stuck CONFIRMING_SEATS after lease timeout
        BS->>IS: Retry confirm (same bookingId)
        IS-->>BS: Idempotent CONFIRMED (or 409 if lock expired)
        BS->>BS: Continue success or refund branch; never leave seat BOOKED with booking PENDING
    end
```

### 5.1 Booking state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : booking created
    PENDING --> CONFIRMED : seats confirmed / payment captured
    PENDING --> FAILED : definitive payment failure or lock claim rejected
    PENDING --> CANCELLED : customer cancels before payment
    PENDING --> EXPIRED : expiresAt passed, no captured payment
    PENDING --> REFUND_PENDING : captured payment but seats could not be confirmed
    CONFIRMED --> REFUND_PENDING : cancel before cutoff
    EXPIRED --> REFUND_PENDING : late captured payment reconciled
    FAILED --> REFUND_PENDING : late captured payment reconciled
    CANCELLED --> REFUND_PENDING : late captured payment reconciled
    REFUND_PENDING --> REFUNDED : refund confirmed by payment-service
    REFUNDED --> [*]
    FAILED --> [*]
    EXPIRED --> [*]
    CANCELLED --> [*]
```

Invalid transitions are rejected in domain logic and by conditional SQL updates (`WHERE status = :expected AND version = :version`).

---

## 6. Cancellation and refund

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant GW as API Gateway
    participant BS as booking-service
    participant BDB as booking_db
    participant K as Kafka
    participant IS as inventory-service
    participant PS as payment-service
    participant NS as notification-service

    C->>GW: POST /api/v1/bookings/{id}/cancel
    GW->>BS: Forward user identity
    BS->>BDB: Load booking (owner or ADMIN)
    alt Not owner / not cancelled-eligible
        BS-->>C: 403 / 409 INVALID_STATE / 422 CANCELLATION_WINDOW_CLOSED
    else PENDING (unpaid)
        BS->>BDB: BEGIN; PENDING → CANCELLED (CAS), history, outbox(booking.cancelled); COMMIT
        BS->>IS: Release lock by lockId+bookingId (idempotent, best effort with retry)
        BS-->>C: 200 CANCELLED
    else CONFIRMED and now() < showStartAt - 2h
        BS->>BDB: BEGIN; CONFIRMED → REFUND_PENDING (CAS), saga=CANCELLING,<br/>history(CANCELLATION_REQUESTED), outbox(booking.cancelled); COMMIT
        BS-->>C: 202 REFUND_PENDING (refundId/status endpoint)
        K->>NS: booking.cancelled → cancellation notice
        BS->>IS: POST /internal/v1/bookings/{bookingId}/release-seats<br/>(verify active allocation, show not started, BOOKED → RELEASED)
        IS-->>BS: 200 released (idempotent)
        BS->>PS: POST /internal/v1/payments/{paymentId}/refunds<br/>{amount=totalAmount (full refund), reason=CUSTOMER_CANCEL, idempotencyKey=cancel-refund:{bookingId}}
        alt refund initiated
            PS-->>BS: 202 refundId, status PROCESSING
            PS->>PS: Provider refund → SUCCEEDED; refunds row; payment REFUNDED;<br/>outbox(payment.refunded)
            K->>BS: payment.refunded
            BS->>BDB: BEGIN; REFUND_PENDING → REFUNDED, saga=CANCELLED_COMPLETE,<br/>history(REFUNDED), outbox(notification.requested REFUND_COMPLETED); COMMIT
            K->>NS: notification.requested → refund confirmation
        else refund call fails
            BS->>BS: Retry with same idempotencyKey; after threshold saga=MANUAL_REVIEW,<br/>booking stays REFUND_PENDING; seats remain released
        end
    end
```

> Seat release on cancellation is idempotent. Refund failure never re-books the seat (the seat may already be resold), and the booking is never marked `REFUNDED` without a confirmed provider refund.

---

## 7. Booking Saga state overview

```mermaid
stateDiagram-v2
    [*] --> AWAITING_LOCK_CLAIM : booking persisted
    AWAITING_LOCK_CLAIM --> AWAITING_PAYMENT : claim OK
    AWAITING_LOCK_CLAIM --> FAILED : lock expired/claim rejected
    AWAITING_PAYMENT --> PAYMENT_INITIATED : payment.initiated
    AWAITING_PAYMENT --> EXPIRED : expiresAt reached
    PAYMENT_INITIATED --> CONFIRMING_SEATS : payment.success
    PAYMENT_INITIATED --> RELEASING_SEATS : payment.failed
    PAYMENT_INITIATED --> EXPIRING : expiresAt reached, no captured payment
    PAYMENT_INITIATED --> EXPIRING : payment UNKNOWN, reconcile
    CONFIRMING_SEATS --> COMPLETED : inventory confirm OK / booking CONFIRMED
    CONFIRMING_SEATS --> REFUNDING : inventory confirm rejected (expired/conflict)
    CONFIRMING_SEATS --> CONFIRMING_SEATS : retry idempotent confirm after timeout
    RELEASING_SEATS --> FAILED : release done or TTL backstop
    EXPIRING --> EXPIRED : release done, no captured payment
    EXPIRING --> REFUNDING : captured payment detected (late success)
    REFUNDING --> COMPENSATED : payment.refunded
    REFUNDING --> REFUNDING : retry refund idempotently
    REFUNDING --> MANUAL_REVIEW : retry budget exhausted
    MANUAL_REVIEW --> REFUNDING : operator requeue
    COMPLETED --> CANCELLING : cancel accepted (CONFIRMED → REFUND_PENDING)
    AWAITING_PAYMENT --> CANCELLING : cancel PENDING (booking CANCELLED)
    PAYMENT_INITIATED --> CANCELLING : cancel PENDING (booking CANCELLED)
    CANCELLING --> CANCELLED_COMPLETE : pending cancel lock released, or full refund confirmed (booking REFUNDED)
    CANCELLING --> MANUAL_REVIEW : refund exhausted
    FAILED --> REFUNDING : late captured payment
    EXPIRED --> REFUNDING : late captured payment
    CANCELLING --> REFUNDING : late captured payment for CANCELLED booking
    CANCELLED_COMPLETE --> REFUNDING : late captured payment (CANCELLED → REFUND_PENDING)
    CANCELLING --> CANCELLING : retry release/refund
    REFUNDING --> COMPENSATED : payment.refunded (booking REFUNDED)
    CANCELLING --> MANUAL_REVIEW : unrecoverable refund state
```
