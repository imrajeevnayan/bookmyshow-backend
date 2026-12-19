# Kafka Event Design

| Field | Value |
|---|---|
| Status | **Proposed — awaiting approval** |
| Version | 1.0 |
| Related | [HLD.md](HLD.md) · [architecture.md](architecture.md) · [LLD.md](LLD.md) · [database-design.md](database-design.md) · [sequence-diagrams.md](sequence-diagrams.md) |

---

## 1. Design Principles

1. **At-least-once delivery, effectively-once processing.** Kafka does not provide exactly-once effects across external service databases; consumers are idempotent and acknowledge only after a durable local commit.
2. **Transactional Outbox.** Every producer writes business rows and an `outbox_events` row in one local transaction. A relay publishes after commit. Publishing directly inside a business transaction is prohibited.
3. **Inbox dedupe + business guards.** Each consumer records `eventId` in `processed_events` in the same transaction as its business change, and still applies state-machine/version/unique guards against duplicates and out-of-order delivery.
4. **Consumer-driven ordering.** Use an ordering ID as partition key only where ordering is required. Never rely on cross-topic ordering or global ordering.
5. **Schema discipline.** JSON with explicit `schemaVersion`; additive evolution only. JSON money values are decimal strings (e.g. `"450.00"`), never floats.
6. **No PII or secrets in events.** Use userIds; Notification Service resolves contact data from user-service. No emails, phone numbers, tokens, card-like data or credentials.
7. **Topic names are stable contracts.** Retry/DLQ topics are infrastructure companions named `<topic>.retry` and `<topic>.dlq` (logical names; Spring Kafka suffix configuration may render them as `-retry`/`-dlq` if preferred, but only one convention must be used in implementation).

---

## 2. Event Envelope

Every message value is a JSON object with this envelope:

```json
{
  "eventId": "8f1c2a8e-5a8e-4f8e-9d3e-3c1f6b7a9e11",
  "eventType": "booking.confirmed",
  "schemaVersion": 1,
  "occurredAt": "2026-12-17T10:15:30.123Z",
  "aggregateType": "BOOKING",
  "aggregateId": "3a6f2a2e-1b5c-4c6d-8e7f-9a0b1c2d3e4f",
  "correlationId": "b0e7d5a1-2f0a-4e6c-9d3d-7c8b9a0e1f22",
  "causationId": "payment-success-event-id-or-null",
  "producer": "booking-service",
  "partitionKey": "3a6f2a2e-1b5c-4c6d-8e7f-9a0b1c2d3e4f",
  "payload": {}
}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `eventId` | UUID string | Yes | Globally unique; generated when outbox row is created; used by inbox dedupe |
| `eventType` | string | Yes | Stable name, e.g. `payment.success` |
| `schemaVersion` | integer | Yes | Starts at 1; incremented for backward-compatible additive changes only |
| `occurredAt` | ISO-8601 UTC | Yes | Domain event time from DB clock or app clock; not used for seat expiry decisions |
| `aggregateType` / `aggregateId` | string / UUID | Yes | Owning aggregate |
| `correlationId` | UUID | Yes | Traces the originating request/saga across services; also in logs |
| `causationId` | UUID or null | Required for reaction events | `eventId` of the event that caused this event; null for root events (e.g. first `booking.created` / `payment.initiated`) |
| `producer` | string | Yes | Service name |
| `partitionKey` | string | Yes | Must equal the Kafka record key |
| `payload` | object | Yes | Topic-specific fields below |

**Kafka headers:** `eventId`, `eventType`, `schemaVersion`, `correlationId`, `causationId`, `producer`, `traceparent` (OpenTelemetry propagation). Headers are conveniences for routing/observability; the value envelope is authoritative.

**Serialization:** Spring Kafka `JsonSerializer`/`JsonDeserializer` with trusted packages restricted; no Java type headers required (consumers deserialize to their own versioned record and ignore unknown fields). Unknown `schemaVersion` greater than supported → non-retryable error to DLQ so it is not silently mis-parsed. Contract tests validate producer/consumer compatibility.

---

## 3. Topic Inventory

| Topic | Class | Producer | Key | Partitions (prod) | Retention | Cleanup |
|---|---|---|---|---|---|---|
| `booking.created` | Required | booking-service | `bookingId` | 12 | 7 days | delete |
| `booking.confirmed` | Required | booking-service | `bookingId` | 12 | 30 days | delete |
| `booking.cancelled` | Required | booking-service | `bookingId` | 12 | 30 days | delete |
| `booking.expired` | Required | booking-service | `bookingId` | 12 | 30 days | delete |
| `payment.initiated` | Required | payment-service | `bookingId` | 12 | 30 days | delete |
| `payment.success` | Required | payment-service | `bookingId` | 12 | 30 days | delete |
| `payment.failed` | Required | payment-service | `bookingId` | 12 | 30 days | delete |
| `seat.locked` | Required | inventory-service | `lockId` | 24 | 7 days | delete |
| `seat.released` | Required | inventory-service | `lockId` | 24 | 7 days | delete |
| `notification.requested` | Required | booking-service | `recipientUserId` | 12 | 7 days | delete |
| `booking.failed` | Supplemental | booking-service | `bookingId` | 12 | 7 days | delete |
| `payment.refunded` | Supplemental | payment-service | `bookingId` | 12 | 30 days | delete |
| `movie.changed` | Supplemental | movie-service | `movieId` | 6 | 30 days | delete |
| `theatre.changed` | Supplemental | theatre-service | `theatreId` | 6 | 30 days | delete |
| `show.changed` | Supplemental | show-service | `showId` | 6 | 30 days | delete |

Retry/DLQ companions inherit retention unless stated: `.retry` = topic retention (7 days), `.dlq` = 30 days. Production replication factor = 3, `min.insync.replicas = 2`, producer `acks = all`, `enable.idempotence = true`, `max.in.flight.requests.per.connection ≤ 5`. Local Docker Compose uses RF=1. Partition counts are starting points verified by load tests; partition count can be increased (never decreased). Adding partitions remaps keys for new records; existing historical records are not moved, so ordering is only guaranteed per key within a partition and consumers must remain idempotent under any resizing.

### 3.1 Consumer group map

| Consumer group | Service | Subscribed topics | Purpose |
|---|---|---|---|
| `payment-service-booking-context` | payment-service | `booking.created` | Cache booking payment context (Redis, TTL = expiry) for fast initiation; not authoritative |
| `booking-saga` | booking-service | `payment.initiated`, `payment.success`, `payment.failed`, `payment.refunded` | Advance/compensate booking Saga |
| `notification-service` | notification-service | `booking.confirmed`, `booking.cancelled`, `booking.expired`, `notification.requested` | Outbound lifecycle emails (booking confirmed/cancelled/expired) and payment/refund emails (EMAIL only in MVP; SMS schema-supported but disabled) |
| `search-service-indexer` | search-service | `movie.changed`, `theatre.changed`, `show.changed` | Upsert search documents |
| `search-service-availability` | search-service | `seat.locked`, `seat.released` | Indicative show availability projection (LWW by `availabilityVersion`) |
| `analytics-lifecycle` | external/analytics (optional, not part of MVP services) | `booking.*`, `booking.failed`, `payment.*`, `seat.*` | Audit/analytics integration |

> Notification Service does **not** consume `payment.failed` or `payment.refunded` directly in the baseline: Booking Service converts Saga outcomes into `notification.requested` (payment failure and refund progress/completion), while `booking.confirmed/cancelled/expired` directly trigger lifecycle notifications. This prevents duplicate/contradictory customer messages.

---

## 4. Required Topics — Detailed Contracts

### 4.1 `booking.created`

| Property | Value |
|---|---|
| Producer | booking-service (same tx as booking insert) |
| Consumers / groups | payment-service / `payment-service-booking-context`; optional analytics |
| Key / ordering | `bookingId` — all events for one booking ordered |
| Retry / DLQ | Consumer: 3 retries, 1 s exponential ×2 max 10 s → `booking.created.dlq`; cache failure is non-critical (fallback to sync booking API) |
| Consumer idempotency | SET cached context keyed `pay:ctx:{bookingId}` with payload equality check; TTL = `expiresAt - now`; duplicates are harmless overwrites |

```json
{
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "showId": "9b2d...",
  "lockId": "c4e1...",
  "seatIds": ["seat-uuid-1", "seat-uuid-2"],
  "totalAmount": "450.00",
  "currency": "INR",
  "status": "PENDING",
  "expiresAt": "2026-12-17T10:20:00Z",
  "showStartAt": "2026-12-17T13:30:00Z",
  "createdAt": "2026-12-17T10:15:00Z"
}
```

> No payment method or PII. Payment initiation still performs an authoritative `GET /internal/v1/bookings/{id}/payment-context`; the cache only avoids a call for clearly invalid/expired requests and reduces latency.

### 4.2 `booking.confirmed`

| Property | Value |
|---|---|
| Producer | booking-service (same tx as `PENDING/… → CONFIRMED`) |
| Consumers / groups | notification-service / `notification-service` (persist notification intent; confirmation email with ticket/QR); optional analytics |
| Key / ordering | `bookingId` |
| Retry / DLQ | `LIFECYCLE_NOTIFICATION` profile (4 retries: 30 s, 2 m, 10 m, 30 m → `booking.confirmed.dlq` + alert). `notification-service` records a `notifications` row before send; duplicate eventId is skipped; sender retries the DB row independently |
| Consumer idempotency | Inbox `(eventId, consumerGroup)` + unique `notifications(source_event_id, channel)`; sending is idempotent per notification row (retry same row, never duplicate a succeeded channel) |

```json
{
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "showId": "9b2d...",
  "movieTitle": "Example Movie",
  "theatreName": "Example Multiplex",
  "screenName": "Screen 3",
  "cityName": "Bengaluru",
  "showStartAt": "2026-12-17T13:30:00Z",
  "seats": [
    {"seatId": "seat-uuid-1", "seatLabel": "H12", "category": "PREMIUM", "price": "250.00"},
    {"seatId": "seat-uuid-2", "seatLabel": "H13", "category": "PREMIUM", "price": "200.00"}
  ],
  "totalAmount": "450.00",
  "currency": "INR",
  "paymentId": "e5a0...",
  "ticketNumber": "BMS-3A6F2A2E",
  "confirmedAt": "2026-12-17T10:16:42Z"
}
```

`movieTitle`, `theatreName`, `screenName`, `cityName` and per-seat price/label come from the booking's display snapshot captured at creation (via inventory quote), so Notification Service needs only userId → contact lookup from user-service.

### 4.3 `booking.cancelled`

| Property | Value |
|---|---|
| Producer | booking-service (same tx as `CONFIRMED/PENDING → REFUND_PENDING/CANCELLED` or cancellation accepted) |
| Consumers / groups | notification-service / `notification-service`; optional analytics |
| Key / ordering | `bookingId` |
| Retry / DLQ | Notification profile; DLQ `booking.cancelled.dlq` |
| Consumer idempotency | Inbox + unique `notifications(dedupe_key, channel)` (`booking-cancelled:{bookingId}`); notification is "cancellation accepted" (refund completion arrives separately via `notification.requested`) |

```json
{
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "showId": "9b2d...",
  "previousStatus": "CONFIRMED",
  "newStatus": "REFUND_PENDING",
  "cancelledBy": "CUSTOMER",
  "reasonCode": "CUSTOMER_REQUEST",
  "refundRequired": true,
  "refundAmount": "450.00",
  "currency": "INR",
  "cancelledAt": "2026-12-17T11:00:00Z"
}
```

`newStatus` is `CANCELLED` for an unpaid PENDING booking (`refundRequired=false`, `refundAmount="0.00"`) and `REFUND_PENDING` when money must be refunded (or when a captured payment is discovered later; a separate cancellation event is not re-emitted for late capture).

### 4.4 `booking.expired`

| Property | Value |
|---|---|
| Producer | booking-service (same tx as `PENDING → EXPIRED` or `PENDING → REFUND_PENDING` when late capture already known) |
| Consumers / groups | notification-service / `notification-service`; optional analytics |
| Key / ordering | `bookingId` |
| Retry / DLQ | Notification profile; DLQ `booking.expired.dlq` |
| Consumer idempotency | Inbox + unique `notifications(dedupe_key, channel)`. Baseline: always creates a `BOOKING_EXPIRED` email intent; consumer still acks duplicates/out-of-order |

```json
{
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "showId": "9b2d...",
  "previousStatus": "PENDING",
  "newStatus": "EXPIRED",
  "expiredAt": "2026-12-17T10:20:00Z",
  "lockReleased": true,
  "paymentStateAtExpiry": "UNKNOWN"
}
```

If payment was already captured at expiry, Booking transitions to `REFUND_PENDING`, emits `booking.expired` with `newStatus: "REFUND_PENDING"` and triggers refund; a successful capture is never confirmed after expiry.

### 4.5 `payment.initiated`

| Property | Value |
|---|---|
| Producer | payment-service (same tx as payment/attempt creation) |
| Consumers / groups | booking-service / `booking-saga` |
| Key / ordering | `bookingId` |
| Retry / DLQ | Critical Saga profile: 6 retries, 2 s exponential ×2 max 60 s → `payment.initiated.dlq`; Booking Saga recovery worker continues polling/status checks independently |
| Consumer idempotency | Inbox `(eventId, booking-saga)` + Saga CAS transition `AWAITING_PAYMENT → PAYMENT_INITIATED`; duplicate/out-of-order ignored if already further along |

```json
{
  "paymentId": "e5a0...",
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "amount": "450.00",
  "currency": "INR",
  "status": "PENDING",
  "provider": "SANDBOX",
  "expiresAt": "2026-12-17T10:20:00Z",
  "initiatedAt": "2026-12-17T10:15:40Z"
}
```

> `payment.initiated` is emitted from the same local tx that creates the `payments` row, before the provider intent call; `providerPaymentRef` and any `nextAction` are persisted on `payments`/`payment_attempts` later and are not part of this event. `booking-saga` only needs `paymentId`/`bookingId` to advance `AWAITING_PAYMENT → PAYMENT_INITIATED`.

### 4.6 `payment.success`

| Property | Value |
|---|---|
| Producer | payment-service (same tx as payment → SUCCEEDED from verified webhook or reconciliation) |
| Consumers / groups | booking-service / `booking-saga`; optional analytics |
| Key / ordering | `bookingId` |
| Retry / DLQ | Critical Saga profile; `payment.success.dlq`; stuck bookings recovered by Saga worker querying payment status/reconciliation |
| Consumer idempotency | Inbox + booking/saga CAS. If booking is PENDING but lock expired or confirm rejected → `REFUND_PENDING/REFUNDING`. If booking already CONFIRMED → no-op. If booking FAILED/EXPIRED/CANCELLED → refund path. Late-arriving older success after refund is ignored |

```json
{
  "paymentId": "e5a0...",
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "amount": "450.00",
  "currency": "INR",
  "status": "SUCCEEDED",
  "provider": "SANDBOX",
  "providerPaymentRef": "sbx_pay_123",
  "providerEventId": "evt_sbx_789",
  "capturedAt": "2026-12-17T10:16:30Z"
}
```

### 4.7 `payment.failed`

| Property | Value |
|---|---|
| Producer | payment-service (same tx as payment → FAILED from definitive decline or reconciliation; **never** emitted merely on timeout) |
| Consumers / groups | booking-service / `booking-saga`; optional analytics |
| Key / ordering | `bookingId` |
| Retry / DLQ | Critical Saga profile; `payment.failed.dlq` |
| Consumer idempotency | Inbox + Saga CAS to `RELEASING_SEATS` from `AWAITING_PAYMENT`/`PAYMENT_INITIATED`/`RELEASING_SEATS`; duplicate ignored if already FAILED/REFUNDING/terminal; booking stays PENDING until release step completes |

```json
{
  "paymentId": "e5a0...",
  "bookingId": "3a6f2a2e-...",
  "userId": "7c1e...",
  "amount": "450.00",
  "currency": "INR",
  "status": "FAILED",
  "provider": "SANDBOX",
  "providerPaymentRef": "sbx_pay_123",
  "failureCode": "INSUFFICIENT_FUNDS",
  "definitive": true,
  "failedAt": "2026-12-17T10:16:10Z"
}
```

### 4.8 `seat.locked`

| Property | Value |
|---|---|
| Producer | inventory-service (same tx as seat/state/audit/outbox insert) |
| Consumers / groups | search-service / `search-service-availability` (indicative availability only); optional analytics |
| Key / ordering | `lockId` (aggregate ID; avoids one hot partition per popular show). Availability updates are made order-independent via `availabilityVersion` (per-show monotonic) + absolute `availableSeats` |
| Retry / DLQ | 3 retries, 500 ms → 2 s → 5 s → `seat.locked.dlq`; projection is rebuilt/reconciled periodically from inventory authoritative API/events |
| Consumer idempotency | Apply to show index doc only if incoming `availabilityVersion` > stored `availabilityVersion` (external version/scripted update); duplicates/out-of-order are ignored |

```json
{
  "lockId": "c4e1...",
  "showId": "9b2d...",
  "seatIds": ["seat-uuid-1", "seat-uuid-2"],
  "seatCount": 2,
  "availableSeats": 117,
  "availabilityVersion": 1842,
  "expiresAt": "2026-12-17T10:20:00Z",
  "lockedAt": "2026-12-17T10:15:00Z"
}
```

### 4.9 `seat.released`

| Property | Value |
|---|---|
| Producer | inventory-service (owner release, expiry, cancellation/allocation release, failed-booking release; same tx as DB change) |
| Consumers / groups | search-service / `search-service-availability`; optional analytics |
| Key / ordering | `lockId` (lock lifecycle ordered per lock; cross-lock projection ordered by `availabilityVersion`) |
| Retry / DLQ | 3 retries, 500 ms → 2 s → 5 s → `seat.released.dlq`; reconcile projection periodically |
| Consumer idempotency | Same LWW guard on `availabilityVersion`; absolute seat count prevents drift from out-of-order delivery |

```json
{
  "lockId": "c4e1...",
  "showId": "9b2d...",
  "bookingId": null,
  "seatIds": ["seat-uuid-1", "seat-uuid-2"],
  "seatCount": 2,
  "reason": "LOCK_EXPIRED",
  "availableSeats": 119,
  "availabilityVersion": 1850,
  "releasedAt": "2026-12-17T10:20:01Z"
}
```

`reason` values: `OWNER_RELEASE`, `LOCK_EXPIRED`, `BOOKING_FAILED`, `CANCELLATION`, `ADMIN_RELEASE`, `CONFIRMATION_REJECTED`. Confirmation itself does not emit `seat.released` (seats remain unavailable; the show document already reflected them as unavailable at lock time). A show reached 0 available when all seats were locked; expiry/cancellation increments it back.

### 4.10 `notification.requested`

| Property | Value |
|---|---|
| Producer | booking-service (payment failure, refund in progress, refund completed; same tx as the triggering booking/Saga state change) |
| Consumers / groups | notification-service / `notification-service` |
| Key / ordering | `recipientUserId` (per-user message ordering; a notification with missing recipient should be rejected before outbox) |
| Retry / DLQ | `GENERIC_NOTIFICATION` profile (4 retries: 30 s, 2 m, 10 m, 1 h) → `notification.requested.dlq` + alert; failed sends leave the notification row `FAILED`/exhausted with alert for ops replay |
| Consumer idempotency | Inbox + unique `notifications(dedupe_key, channel)`; `dedupeKey` is stable across producer retries (e.g. `refund-completed:{bookingId}`, `refund-in-progress:{bookingId}`, `payment-failed:{bookingId}`) |

```json
{
  "recipientUserId": "7c1e...",
  "templateKey": "REFUND_COMPLETED",
  "channels": ["EMAIL"],
  "variables": {
    "bookingId": "3a6f2a2e-...",
    "amount": "450.00",
    "currency": "INR",
    "reasonCode": "CUSTOMER_CANCEL"
  },
  "dedupeKey": "refund-completed:3a6f2a2e-...",
  "priority": "NORMAL",
  "requestedAt": "2026-12-17T11:02:00Z"
}
```

`templateKey` must be one of the allowlisted templates (`PAYMENT_FAILED`, `REFUND_IN_PROGRESS`, `REFUND_COMPLETED`; optional `BOOKING_REMINDER` later); unknown keys are rejected by notification-service validation. `channels` baseline is `["EMAIL"]` (the schema supports `SMS`, disabled by config in MVP). Templates are owned by notification-service. Contact details are resolved from user-service at send time and never placed on Kafka. Lifecycle emails (`BOOKING_CONFIRMED`, `BOOKING_CANCELLED`, `BOOKING_EXPIRED`) come from the corresponding `booking.*` events, not `notification.requested`.

---

## 5. Supplemental Topics

| Topic | Key | Producer → Consumer (group) | Payload summary | Retry / DLQ |
|---|---|---|---|---|
| `booking.failed` | `bookingId` | booking-service → analytics (optional); notifications go through `notification.requested` | `bookingId, userId, showId, failureCode, failedAt, paymentId?` | 3 retries → `.dlq` |
| `payment.refunded` | `bookingId` | payment-service → booking-service (`booking-saga`); optional analytics | `refundId, paymentId, bookingId, amount, currency, refundType (AUTO_COMPENSATION/CANCELLATION/ADMIN_PARTIAL), fullRefund, paymentStatus, refundedAt, reasonCode` | Critical Saga profile → `.dlq` |
| `movie.changed` | `movieId` | movie-service → search-service (`search-service-indexer`) | `eventType (CREATED/UPDATED/ARCHIVED), movieId, version, title, slug, description, durationMinutes, releaseDate, certificate, status, genres[], languages[], posterUrl, trailerUrl, updatedAt` | 5 retries, 1 s exponential max 16 s → `.dlq`; rebuild via reindex |
| `theatre.changed` | `theatreId` | theatre-service → search-service (`search-service-indexer`) | `eventType, theatreId, version, city{id,name,state}, name, addressLine1, addressLine2, locality, pincode, latitude, longitude, status, screens[{screenId,name,layoutVersion,seatCount,status}], updatedAt` | same as above |
| `show.changed` | `showId` | show-service → search-service (`search-service-indexer`) | `eventType (PUBLISHED/UPDATED/CANCELLED), showId, version, movieId, movieTitle, genres[], languages[], theatreId, theatreName, screenId, screenName, cityId, cityName, languageCode, format, startTime, endTime, minimumPrice, currency, status, updatedAt` | same as above |

Catalog events carry a full display snapshot (event-carried state transfer) so search indexing needs no synchronous call to source services in the normal path. The `shows` index maintains an indicative `availableSeats` and `availabilityVersion` from `seat.*` events; catalog events must not overwrite that field.

**`payment.refunded` payload example**

```json
{
  "refundId": "f91d...",
  "paymentId": "e5a0...",
  "bookingId": "3a6f2a2e-...",
  "amount": "450.00",
  "currency": "INR",
  "refundType": "AUTO_COMPENSATION",
  "fullRefund": true,
  "paymentStatus": "REFUNDED",
  "reasonCode": "LOCK_EXPIRED",
  "refundedAt": "2026-12-17T10:21:10Z"
}
```

For `ADMIN_PARTIAL` with `fullRefund=false`, Booking Service records a history/audit note if appropriate but does not change a `CONFIRMED` booking to `REFUNDED`. Notification Service is not a direct consumer; Booking emits `notification.requested (REFUND_COMPLETED)` only when a Saga refund of the full booking amount completes (`REFUNDING`/`CANCELLING` Saga path). Standalone admin partial refunds never change booking status or trigger refund-completed notifications.

---

## 6. Retry, DLQ and Offset Management

### 6.1 Retry profiles

| Profile | Used by | Attempts after initial | Backoff | After exhaustion |
|---|---|---|---|---|
| `CACHE` | `booking.created` (payment context cache) | 2 | 1 s, 5 s | `.dlq`; cache miss falls back to sync API |
| `CRITICAL_SAGA` | `payment.initiated`, `payment.success`, `payment.failed`, `payment.refunded` | 5 | 2 s ×2 up to 60 s (2,4,8,16,32 s) | `.dlq` + alert; Booking Saga recovery worker reconciles from persisted state and payment status queries |
| `LIFECYCLE_NOTIFICATION` | `booking.confirmed`, `booking.cancelled`, `booking.expired` | 4 | 30 s, 2 m, 10 m, 30 m | `.dlq` + alert; notification can be replayed/re-sent by ops |
| `GENERIC_NOTIFICATION` | `notification.requested` | 4 | 30 s, 2 m, 10 m, 1 h | `.dlq` + alert |
| `CATALOG_INDEX` | `movie.changed`, `theatre.changed`, `show.changed` | 4 | 1 s, 2 s, 4 s, 8 s | `.dlq` + alert; full reindex available |
| `AVAILABILITY_PROJECTION` | `seat.locked`, `seat.released` | 2 | 500 ms, 2 s | `.dlq`; periodic authoritative reconcile repairs show counts |

Spring Kafka `@RetryableTopic` non-blocking retries are used with retry topics (one retry topic per profile delay or one suffix topic with configured backoff; the implementation must document the exact topic naming it configures). Retry topics isolate transient failures so they do not block the main partition (a blocking `DefaultErrorHandler` backoff would otherwise stall the partition).

**Non-retryable errors** (schema/unknown version, malformed payload, invariant violation that can never succeed, permanent authorization failure) bypass retry and go straight to `.dlq` with a `NonRetryableException` marker. Transient errors (timeouts, DB connectivity, 5xx from dependencies, lock conflicts on internal rows) are retryable.

### 6.2 DLQ contract

- DLQ record value is the original event value unchanged.
- DLQ headers include: original topic/partition/offset, exception class, sanitized message, attempt count, `failedAt`, `eventId`, `correlationId`.
- DLQ depth > 0 for `CRITICAL_SAGA` or any growth triggers an alert. `ops-dlq-inspector` (manual/runbook consumer, not an app service) can inspect and replay.
- Replay publishes the original event to the original topic (or a dedicated replay topic) after the causing bug is fixed. Replay is safe because consumers are idempotent; a replayed `payment.success` for an already-refunded booking is ignored, etc.
- DLQ retention 30 days; archived to object storage if longer audit is required (future).

### 6.3 Consumer configuration and offsets

- `enable.auto.commit=false`; acknowledge only after the listener's local DB transaction commits (including `processed_events` insert and outbox rows). Use manual immediate acknowledgement for critical listeners so a crash does not commit an offset before durable effects.
- If processing succeeds but ack/commit fails → redelivery → inbox/state guard makes it a no-op.
- If processing fails before commit → transaction rolls back, no offset commit; error handler forwards to retry topic or DLQ, and only then commits the original offset (after the retry/DLQ publish is acknowledged). If that forward fails, the original offset is not committed and the record is re-consumed.
- `max.poll.records`, `max.poll.interval.ms` sized so a batch cannot exceed the interval. For notification, the listener transaction only inserts/updates the `notifications` row and `processed_events`; a separate sender worker claims rows with a lease and sends outside any Kafka listener or DB transaction, updating row status with bounded retries (see §4.10 and LLD §11.3). This avoids holding a Kafka partition while an SMTP/SMS provider is slow.
- Consumer concurrency ≤ partitions. `spring.kafka.listener.concurrency` set per topic (e.g. 3–6 for Saga notification, 6–12 for search indexing, low for critical saga per pod to preserve per-key ordering). Ordering for a key is preserved only if records for that key are processed serially; Saga handlers enforce per-booking CAS, and duplicate/late events are handled defensively.

---

## 7. Producer Outbox and Publisher Semantics

Canonical table (created in every producing database via that service's Flyway migration; see [database-design.md §2](database-design.md#2-shared-technical-table-patterns-replicated-per-database)):

`outbox_events(id UUID PK, aggregate_type, aggregate_id, event_type, topic, event_key, schema_version, correlation_id, causation_id, payload JSONB, headers JSONB, status PENDING|PUBLISHED|FAILED, attempts, next_attempt_at, created_at, published_at, last_error)`

- **Write:** business transaction inserts state + `outbox_events(status='PENDING')` atomically. The outbox row's `id` is the event's `eventId`.
- **Relay:** each producing service runs a relay scheduler (e.g. every 250–500 ms) or is triggered after commit. It selects due rows with `FOR UPDATE SKIP LOCKED LIMIT 100`, publishes via `KafkaTemplate.send(topic, eventKey, envelope)` and waits for broker acknowledgement (bounded timeout), then marks rows `PUBLISHED` in a new transaction. On failure it increments `attempts`, sets `next_attempt_at` with capped exponential backoff + jitter, stores sanitized `last_error`; row stays `PENDING/FAILED`.
- **Crash window:** broker ack may succeed while the DB update marking `PUBLISHED` fails → event is published twice; consumers must be idempotent. The opposite (marked published before broker ack) is prevented by ordering the actions as publish → ack → mark published.
- **Metrics/alerts:** pending count, oldest pending age (alert > 60 s), failed attempts, publish latency.
- **Retention:** purge `PUBLISHED` rows older than 7 days; archive if needed. Relay throughput scales by adding publisher worker threads and partitions; `SKIP LOCKED` lets multiple service replicas relay concurrently.

---

## 8. Consumer Idempotency Patterns

1. **Inbox row:** `INSERT INTO processed_events(event_id, consumer_group, processed_at) VALUES (?, ?, now())` in the same transaction as business state. Primary-key conflict = already processed → commit/skip/ack. `(event_id, consumer_group)` PK means different consumer groups process independently.
2. **State-machine CAS:** e.g. `UPDATE bookings SET status='CONFIRMED', version=version+1 WHERE id=? AND status='PENDING' AND version=?`. Zero rows updated on duplicate/out-of-order → no-op; verify current state to decide ack vs. special handling (e.g. captured payment for expired booking triggers refund even if booking isn't PENDING).
3. **Business unique constraints:** `seat_allocations` active partial unique; `notifications(dedupe_key, channel)`; `refund` idempotency key; `webhooks(provider, provider_event_id)`.
4. **Version guards for projections:** search index applies catalog docs with aggregate `version` and show availability with `availabilityVersion`.
5. **Never** ack before commit; never rely only on Kafka's consumer offset for dedupe, because retries/rebalances/replays redeliver already-processed records.

---

## 9. Event Sequence Examples

### 9.1 Successful booking (event timeline)

```mermaid
sequenceDiagram
    participant BS as booking-service
    participant K as Kafka
    participant PS as payment-service
    participant NS as notification-service
    BS->>K: booking.created (key bookingId)
    K->>PS: cache payment context
    PS->>K: payment.initiated (key bookingId)
    K->>BS: saga → PAYMENT_INITIATED
    PS->>K: payment.success (key bookingId)
    K->>BS: saga → CONFIRMING_SEATS → confirm inventory → CONFIRMED
    BS->>K: booking.confirmed (key bookingId)
    K->>NS: ticket/QR + confirmation
```

### 9.2 Late success after expiry

```mermaid
sequenceDiagram
    participant BS as booking-service
    participant K as Kafka
    participant PS as payment-service
    participant IS as inventory-service
    participant NS as notification-service
    Note over BS: expiry worker releases lock; booking EXPIRED; booking.expired emitted
    PS->>K: payment.success (late, key bookingId)
    K->>BS: booking-saga sees EXPIRED booking (never calls inventory confirm)
    BS->>BS: Tx: EXPIRED → REFUND_PENDING, saga → REFUNDING, outbox(notification.requested REFUND_IN_PROGRESS)
    BS->>IS: release lock (idempotent no-op if already expired/released)
    BS->>PS: internal full refund (idempotencyKey auto-refund:{bookingId})
    PS->>K: payment.refunded
    K->>BS: booking REFUND_PENDING → REFUNDED, saga → COMPENSATED
    BS->>K: notification.requested REFUND_COMPLETED (outbox)
    K->>NS: refund confirmation email
```

---

## 10. Topic Governance and Testing

- Topic creation/alteration is automated (IaC or Kafka Admin in the infrastructure module) with explicit partition/RF/retention config; no auto-topic creation in production.
- Producer/consumer contract tests validate envelope fields, required payload fields, and schema version compatibility. A breaking change requires a new topic version and migration plan; additive fields only otherwise.
- Consumer groups alert on lag > threshold and on processing error rate; DLQ alarm; outbox oldest-age alarm.
- Detailed class/package design for producers/consumers and outbox/inbox is in [LLD.md §7–§8](LLD.md); SQL in [database-design.md](database-design.md).
