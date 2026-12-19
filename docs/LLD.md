# Low-Level Design (LLD)

| Field | Value |
|---|---|
| Status | **Proposed — awaiting approval** |
| Version | 1.0 |
| Related | [HLD.md](HLD.md) · [architecture.md](architecture.md) · [database-design.md](database-design.md) · [kafka-event-design.md](kafka-event-design.md) · [api-specification.md](api-specification.md) · [sequence-diagrams.md](sequence-diagrams.md) |

> This is a class, package and algorithm-level design. No Java source code is produced in Phase 1. Class/method names are implementation contracts; small helper names may change while responsibilities, transactions and boundaries stay intact.

---

## 1. Conventions and Shared Technical Patterns

### 1.1 Repository and module layout

Java 21, Spring Boot 3.x, Maven multi-module repository:

| Module | Type | Responsibility |
|---|---|---|
| `platform-parent` (`pom.xml`) | POM | Dependency/version management (Spring Boot BOM, Spring Cloud BOM, Resilience4j, Flyway, Kafka, OpenAPI, Testcontainers), compiler/checkstyle/SpotBugs configs |
| `api-gateway` | Reactive Spring Cloud Gateway app | Edge routing, JWT validation, RBAC path rules, rate limiting, correlation ID, CORS; **no database, no JPA** |
| `discovery-server` | Eureka server | Service registry (infrastructure module) |
| `config-server` | Spring Cloud Config server | Optional centralized external config; services keep safe local defaults for dev |
| `user-service`, `movie-service`, `theatre-service`, `show-service`, `inventory-service`, `booking-service`, `payment-service`, `notification-service`, `search-service` | Spring MVC apps | One deployable per bounded context |
| `infrastructure/` | Docker Compose, Kafka topic init, Prometheus/Grafana/Jaeger config | Local run and observability assets (Phase 2+, not built now) |

**No shared "common business" JAR.** Each service duplicates small technical building blocks (error envelope, outbox relay, inbox guard, security converter, correlation filter) so it remains independently deployable. Parent POM only manages dependency versions and build plugins.

### 1.2 Package template inside every service

```text
src/main/java/com/bookmyshow/<service>/
  <Service>Application.java
  api/
    <public|internal>/          # @RestController, request/response records, Bean Validation annotations
    error/                      # @RestControllerAdvice, ApiError, FieldErrorItem, ErrorCode enum
    mapper/                     # MapStruct or explicit mapper: DTO <-> domain/entity
  application/
    service/                    # @Service use cases, transaction boundaries, ownership checks
    command/ query/             # command/query records
    port/                       # interfaces for external dependencies (payment provider, lock cache, event publisher)
    scheduler/                  # expiry/reconciliation/outbox/notification workers
  domain/
    model/                      # aggregate/entity/value objects; state-transition methods
    enums/                      # status enums matching DB CHECKs
    statemachine/               # allowed transitions + guard methods
    exception/                  # typed business exceptions
  infrastructure/
    persistence/
      entity/                   # JPA @Entity classes (or JdbcClient row mappings for inventory hot path)
      repository/               # Spring Data repositories + custom query implementations
    client/                     # OpenFeign clients + request/response records + fallback/error decoder
    cache/                      # Redis templates, Lua scripts, key builders
    messaging/
      outbox/                   # OutboxWriter, OutboxRelay, OutboxEvent entity/repository
      inbox/                    # ProcessedEvent entity/repository + InboxGuard
      producer/                 # domain event factories (envelope builders)
      consumer/                 # @KafkaListener classes, idempotent handlers
    security/                   # JWT converter, service-token filter/feign interceptor, internal auth config
    config/                     # @ConfigurationProperties records, beans for clients, Kafka, Resilience4j, OpenAPI
  resources/
    application.yml
    db/migration/               # Flyway V*.sql
```

### 1.3 Shared technical classes (duplicated per service)

| Building block | Key classes | Contract |
|---|---|---|
| Error handling | `ApiError`, `ErrorCode`, `GlobalExceptionHandler` | Standard envelope from API spec §1.3; maps typed exceptions, validation, security, dependency failures |
| Correlation | `CorrelationIdFilter` (Gateway + services) | Read valid UUID `X-Correlation-Id` or generate; put in MDC and response header; propagate in Feign/Kafka |
| Caller identity | `ActorContext` (`userId`, `roles`, `isAdmin()`) + `ActorContextResolver` | Derived from validated `JwtAuthenticationToken`; never trust client identity headers except internal service calls |
| Idempotency | `IdempotencyGuard` + unique business columns (`idempotency_key`, `request_hash`) | Canonical JSON hash (SHA-256, sorted keys, UTC timestamps, decimal strings) stored on aggregate; same key+same hash = replay, same key+different hash = `IDEMPOTENCY_KEY_REUSED`; concurrent insert duplicate (`DataIntegrityViolationException`) retried as replay after first commits |
| Transactions | `@Transactional` on application service methods | Controllers never transactional; no remote calls inside a DB transaction unless the design explicitly says "claim via local tx then remote call" / "local tx then remote call" order is recorded. For simplicity: remote calls are always outside DB transactions; state is persisted around them with explicit intermediate states |
| Outbox | `OutboxEvent` entity, `OutboxRepository`, `OutboxWriter.append(...)`, `OutboxRelay` | Domain tx writes business rows + outbox row; relay polls `FOR UPDATE SKIP LOCKED`, publishes via `KafkaTemplate`, marks `PUBLISHED` after broker ack. Payload stored as JSONB string/Map and envelope built at write time or relay time using persisted `event_id`, `event_type`, `schema_version`, `aggregate_type`, `aggregate_id`, `correlation_id`, `causation_id` |
| Inbox | `ProcessedEvent`, `ProcessedEventRepository`, `InboxGuard.tryMark(eventId, group)` | In consumer transaction: if duplicate skip; otherwise apply state change and insert `(eventId, group)`; ack offset only after transaction commits |
| Kafka consumer error handling | `@RetryableTopic` configs per profile + `DeadLetterPublishingRecoverer` | Non-blocking retry topics, `.dlq` companion, no blocking backoff on main partition; unknown `schemaVersion` non-retryable |
| Service-to-service auth | `ServiceTokenClient` (OAuth2 client credentials or signed service JWT) + Feign `RequestInterceptor` | Adds `Authorization: Bearer <serviceToken>` and `X-Correlation-Id`; scopes per operation; audience = target service |
| Feign resilience | `Resilience4jCircuitBreakerFactory`, `Retryer`, `TimeLimiter` wrappers via Feign decorators | Explicit connect/read timeouts; retries only on idempotent methods (`GET`, `PUT`, `POST` with idempotency header); circuit breaker 503 mapping |
| Observability | Micrometer, Actuator, OpenTelemetry | HTTP server/client metrics, custom counters (`seat_lock_conflict`, `lock_expired`, `saga_stuck`, `outbox_pending_age`, `refund_backlog`), trace propagation through Kafka headers |
| Validation | Jakarta Bean Validation on request records; domain guards in application/domain | Client input rejected at edge with field errors; business invariants enforced in domain + DB |

### 1.4 Transaction and remote-call rule (unless explicitly stated)

1. Validate request + load local state.
2. For idempotent creation: start local transaction, persist intent (`PENDING`/init row) + outbox in one tx, commit.
3. Perform remote calls (Feign) outside the local tx. Each remote call is idempotent via a stable key derived from local aggregate ID (e.g. `claim:{bookingId}`).
4. Start a new local tx to apply remote result via conditional/optimistic state transition + outbox + history. If the response is lost, a scheduler/recovery worker re-drives using local state and idempotent remote API.

For the rare case where a read-only remote call is needed before an initial insert (e.g. booking quote), the remote call happens first; then all writes are one local tx.

### 1.5 Configuration baseline (`application.yml`)

- Datasource: HikariCP separate pool per service; inventory pool sized for lock bursts (not oversized), `connectionTimeout` 2 s, `validationTimeout` 1 s; `lock_timeout`/`statement_timeout` set via Flyway/DB role for inventory (`2s`/`3s`).
- JPA: `spring.jpa.hibernate.ddl-auto=validate`, `open-in-view=false`, UTC `hibernate.jdbc.time_zone=UTC`.
- Flyway: enabled at startup, locations `classpath:db/migration`, baseline-on-migrate false; migrations checked in and forward-only.
- Jackson: JavaTimeModule, `WRITE_DATES_AS_TIMESTAMPS=false`, BigDecimals serialized as strings for API/event DTOs (`@JsonFormat(shape=STRING)` or dedicated money type).
- Redis: Lettuce, command timeout 500 ms–1 s; cache TTLs per use case; locks Redis fail-closed.
- Kafka: producer `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `delivery.timeout.ms` bounded; consumers manual/record ack after commit (`AckMode.RECORD` with sync commit semantics via listener container), `auto.offset.reset=earliest` for new groups, max poll records/interval sized for handlers.
- Resilience4j: sliding window count-based 20; minimum calls 10; failure rate 50%; slow call duration per client; wait open 15 s; half-open 3 calls; time limiter slightly below Feign read timeout; bulkhead semaphore bounded.
- Logging: JSON structured logs, MDC keys `correlationId`, `bookingId`, `paymentId`, `lockId`, `showId`, `eventId`; never log tokens/contacts/payment method tokens.

---

## 2. API Gateway (`api-gateway`)

| Component | Responsibility |
|---|---|
| `GatewayApplication` | Reactive Spring Cloud Gateway + Eureka client + Actuator |
| `RouteConfiguration` | `RouteLocator` definitions per service with path predicates/rewrite; internal `/internal/**` never routed |
| `SecurityConfiguration` | `SecurityWebFilterChain`: permit public endpoints (auth register/login/refresh/logout, GET movies/theatres/shows/seats/search, payment webhook, JWKS), require authenticated JWT elsewhere; `ReactiveJwtDecoder` from user-service JWKS (cached, lazy refresh on kid miss); maps roles to authorities |
| `RbacAuthorizationFilter` / `AuthorizationManager` | Path+method rules: ADMIN for create/update movie, create theatre/screen/layout, create show; owner checks remain in services (Gateway cannot know resource ownership) |
| `CorrelationIdGlobalFilter` | Generate/validate UUID; inject header downstream and response |
| `RateLimitFilter` | `RedisRateLimiter` or custom Lua token bucket keyed by userId (authenticated) or IP (anonymous); route-specific policies; 429 + `Retry-After` |
| `IdentityHeaderSanitizingFilter` | Strip client-supplied `X-User-Id`, `X-Actor-*`, `X-Internal-*`; only forward validated `Authorization` and correlation header |
| `DownstreamErrorHandler` | Map downstream non-2xx JSON through unchanged; map connection failures/timeouts/circuit-open to `503 DEPENDENCY_UNAVAILABLE` / `504 GATEWAY_TIMEOUT` envelope with correlation ID |
| `CorsConfiguration` | Allow configured frontends only |

JWT access token: RS256, 15-minute TTL, claims `sub` (userId), `roles` (`CUSTOMER`,`ADMIN`), `token_version`, `jti`, standard `iss`/`aud`/`exp`. Gateway validates signature/exp/issuer; downstream services re-validate JWT locally (zero-trust) using cached JWKS and apply method-level `@PreAuthorize`.

---

## 3. User Service (`user-service`)

### 3.1 Components

| Layer | Classes | Responsibility |
|---|---|---|
| API | `AuthController`, `UserController`, `InternalUserController` | Register/login/refresh/logout/me/JWKS/internal contact |
| Application | `RegistrationService`, `AuthenticationService`, `TokenService`, `UserProfileService`, `UserContactService` | Use cases, lockout/rotation, transaction boundaries |
| Domain | `User` aggregate, `RefreshToken` entity, `Role` reference, `AccountStatus` | State changes (`recordSuccessfulLogin`, `recordFailedLogin`, `lock`, `disable`) |
| Persistence | `UserRepository`, `RoleRepository`, `RefreshTokenRepository` | JPA; unique email lower-case lookup |
| Security | `PasswordHasher` (`Argon2id` or BCrypt strength ≥12), `JwtIssuer` (Nimbus RSA key), `RefreshTokenGenerator` (secure random 256-bit, SHA-256 stored), `JwtKeyProvider` | Signing keys from config/secret manager; expose JWKS |
| Cache | `JwksCache` optional; no auth state cache required | JWKS served from in-memory keys |

### 3.2 Key flows

**Register** (`POST /api/v1/users/register`): validate email/phone/password policy; normalize email lowercase; hash password; in one tx insert `users` (`ACTIVE`), assign `CUSTOMER` role, return 201 `UserResponse` (no tokens unless product chooses auto-login; baseline register returns user only — frontend logs in). Duplicate email → 409 `EMAIL_ALREADY_REGISTERED` via unique index conflict catch.

**Login** (`POST /api/v1/users/login`): find by lower(email); if not found or password mismatch → generic 401 `INVALID_CREDENTIALS` (same timing class). Check `status` / lock: `DISABLED` → 403 `ACCOUNT_DISABLED`; `LOCKED` with `locked_until` in the future → 423 `ACCOUNT_LOCKED`; an expired temporary lock is treated as active (status reset to `ACTIVE`, `locked_until=NULL`, attempts reset) in the same tx. On wrong credentials increment `failed_login_attempts`; at threshold (e.g. 5) set `locked_until = now() + 15 min`, `status='LOCKED'` in a short tx (response still generic 423/401 per account state, never revealing whether email exists for unknown emails); on success reset attempts, set `last_login_at`, issue access token + refresh token record in one tx. Refresh token returned as opaque value; stored hash + `family_id`.

**Refresh** (`POST /api/v1/users/refresh`): lookup by `token_hash`; reject missing/revoked/expired → 401 `INVALID_REFRESH_TOKEN`. If token already rotated/revoked and reuse detected (revoked row presented), revoke whole `family_id` (theft response) → 401. Otherwise in one tx mark old `revoked_at`, insert new token same family, link `replaced_by_token_id`; issue new access token with current user `token_version` and roles.

**Logout** (`POST /api/v1/users/logout`): if refresh token provided, revoke that token/family; return 204. Idempotent.

**Access token validation downstream:** signature + `exp` + `iss`/`aud`; check `token_version` claim against cached/current user value only on sensitive endpoints if needed (optional Redis cache with short TTL; baseline trusts 15-min token, logout revokes refresh and increments token_version for admin disable). Disabling user increments `token_version`; Gateway/downstream could check via cache for admin actions.

**Internal contact** (`GET /internal/v1/users/{id}/contact`): service token scope `user:contact:read`; returns email/phone/fullName; response marked `Cache-Control: no-store`; never logged.

---

## 4. Movie Service (`movie-service`)

- `MovieController`, `InternalMovieController` (show-service validation/snapshot reads).
- `MovieService`: create (`DRAFT`), update with optimistic lock/ETag (`If-Match` version check), activate/archive transitions; update replaces genre/language join rows in one tx; slug uniqueness.
- `MovieRepository`, `GenreRepository`, `MovieGenreRepository`, `MovieLanguageRepository`; `MovieQueryRepository` for list filters (`status=ACTIVE`, genre, language, pagination).
- Events: `MovieEventFactory` builds `movie.changed` with full display snapshot (`eventType CREATED/UPDATED/ARCHIVED`, version, genres, languages) and writes via `OutboxWriter` in same tx as movie change.
- Internal API for show-service: `GET /internal/v1/movies/{id}` returns active movie summary (title, durationMinutes, status, languages, genres) and validates `status == ACTIVE` for scheduling.

## 5. Theatre Service (`theatre-service`)

- Controllers: `TheatreController`, `ScreenController`, `InternalTheatreController`.
- `TheatreService` (create/list/detail), `ScreenService` (create screen with initial seat layout; publish new layout version), `TheatreQueryRepository` (city/name filters).
- `ScreenLayoutService.createScreen`: validates 1–500 seats, unique labels/positions, category set; one tx inserts `screens` (`layout_version=1`, `seat_count`) and `seats` rows. `updateLayout`: require `If-Match` version match; in one tx bump `layout_version = current + 1`, insert new immutable `seats` rows for the new version, update `screens` version/seat_count. Old seats retained. New layout applies only to shows scheduled afterward (show-service snapshots `screenLayoutVersion`; inventory init uses that version's seats via internal API).
- Internal API for show-service: `GET /internal/v1/screens/{screenId}/layout?version=` returns screen + theatre + city snapshot and seat list (`seatId,rowLabel,seatNumber,seatLabel,seatCategory`) for the requested/pinned layout version; `GET /internal/v1/theatres/{id}`. Validates screen belongs to theatre and is `ACTIVE`.
- Events: `TheatreEventFactory` writes `theatre.changed` on theatre/screen/layout changes with full search snapshot (city, screens with current layout version/seat count).

## 6. Show Service (`show-service`)

### 6.1 Components

| Class | Responsibility |
|---|---|
| `ShowController`, `InternalShowController` | `POST /api/v1/shows` (ADMIN), public list/detail, internal snapshot read for inventory/booking if needed |
| `ShowService` | Orchestrates create/schedule, overlap guard, snapshot fetch, persistence, publish workflow |
| `ShowRepository`, `ShowPricingRepository` | JPA; overlap pre-check `existsOverlapping` for friendly 409 (DB exclusion constraint is final guard) |
| `ShowInventoryInitClient` | Feign `PUT /internal/v1/shows/{showId}/inventory`; timeout/circuit breaker; no retry on 409/400, retry only idempotent timeout with same payload/hash |
| `ShowPublishWorker` | Scheduled worker for `DRAFT` shows whose inventory init failed; retries idempotently; marks `PUBLISHED` + outbox `show.changed`; after max attempts flags `MANUAL_REVIEW`/alert (status remains `DRAFT`, ops can retry) |

### 6.2 Create-show algorithm

1. Validate request (`movieId`, `theatreId`, `screenId`, `cityId?`, `languageCode`, `format`, `startTime` future, pricing categories unique, `endTime = startTime + movie.duration + cleanup buffer`).
2. Synchronously call movie-service (movie must be `ACTIVE`), theatre-service (screen/layout/theatre/city snapshot + seats). Calls use Resilience4j; dependency outage → 503 `DEPENDENCY_UNAVAILABLE` without local writes.
3. In one local tx: compute `minimum_price`, persist `shows` with status `DRAFT` if inventory not yet initialized, or `PUBLISHING` while attempting publish; persist `show_pricing`; persist display snapshots; write `show.changed` outbox only when `PUBLISHED` (not for DRAFT). Commit.
4. Call inventory-service `PUT /internal/v1/shows/{id}/inventory` with full snapshot + seats + per-category prices. Idempotency is enforced inventory-side by canonical request hash.
5. **On 201 or 200 alreadyInitialized:** new tx mark `shows.status=PUBLISHED` (CAS from `PUBLISHING`/`DRAFT`), write `show.changed(PUBLISHED)` outbox; return 201 show response `PUBLISHED`.
6. **On dependency failure/timeout:** set status `DRAFT` (if still `PUBLISHING`), record `last_publish_error` (supporting column or `publishing_attempts`; migration adds `publishing_attempts INTEGER DEFAULT 0`, `last_publish_error VARCHAR(500)` to `shows` — see database note), return **202** with `status DRAFT` and `Location`; publish worker retries. On 4xx conflict (should not happen newly generated UUID) → fail create 409/500 without show or mark DRAFT manual review.
7. Overlap: DB `ex_shows_screen_time_overlap` catches races; map exclusion violation to 409 `SHOW_OVERLAP`.

> Database note: add `publishing_attempts INTEGER NOT NULL DEFAULT 0` and `last_publish_error VARCHAR(500)` to `shows` in the final migration script (non-breaking supporting columns) so the DRAFT retry worker is fully specified.

---

## 7. Search Service (`search-service`)

### 7.1 Components

| Class | Responsibility |
|---|---|
| `SearchController` | `GET /api/v1/search/movies|theatres|shows`; validation, allowlisted sort/filter construction |
| `MovieSearchService`, `TheatreSearchService`, `ShowSearchService` | Build Elasticsearch queries, cache results, map hits to DTOs |
| `ElasticsearchIndexManager` | Ensure aliases/indices/mappings exist at startup (or migration job); read/write aliases `movies`, `theatres`, `shows` |
| `MovieIndexConsumer`, `TheatreIndexConsumer`, `ShowCatalogConsumer`, `ShowAvailabilityConsumer` | Kafka listeners for `movie.changed`, `theatre.changed`, `show.changed`, `seat.locked`, `seat.released` |
| `ProjectionRepository` | Version-guarded upsert/scripted update via Elasticsearch Java client; no JPA/PostgreSQL |
| `SearchResultCache` | Redis cache-aside with short TTLs (e.g. movie detail 5 min, search 30–60 s) and key versioning; cache invalidation optional (TTL-based) to avoid cross-service coupling |

### 7.2 Indexing algorithms

- **Catalog event (`movie.changed`, `theatre.changed`, `show.changed`):** document ID = aggregateId. Upsert with `catalogVersion`; if existing doc has greater `catalogVersion`, ignore stale event. New docs include all display/filter fields. For `show.changed(CANCELLED)`, set `status=CANCELLED` and index remains filterable only if query excludes cancelled; default show queries filter `status=PUBLISHED`.
- **Availability (`seat.locked`, `seat.released`):** update only `availableSeats` + `availabilityVersion` using painless script with condition `params.availabilityVersion > ctx._source.availabilityVersion`; if document missing, retry via retry topic (or ignore until show doc exists, because show.changed arrives before seats can be locked in normal flow; a periodic reconcile fixes missing). Never create a partial show doc from a seat event.
- **Rebuild:** admin/ops job creates `*_v2`, backfills from owning service internal/public paginated APIs and inventory seat counts, verifies counts, swaps alias atomically; rollback alias swap kept 7 days.
- **Degradation:** Elasticsearch errors → 503 `SEARCH_UNAVAILABLE` (no fallback to fake/empty success); Redis cache errors are logged and bypassed (read through to ES).

---

## 8. Inventory Service (`inventory-service`) — Critical Core

### 8.1 Components

| Layer | Classes | Responsibility |
|---|---|---|
| API | `InventorySeatController` (`GET /api/v1/shows/{showId}/seats`), `SeatLockController` (`POST /api/v1/seat-locks`, `DELETE /api/v1/seat-locks/{lockId}`) | Thin controllers, idempotency header handling, DTO mapping |
| Internal API | `InternalInventoryController` | Init, quote, claim, confirm, release, release-seats-by-booking |
| Application | `InventoryInitializationService` | Idempotent show inventory init using canonical request hash |
| Application | `SeatMapQueryService` | Authoritative seat map read; exposes `RELEASED` as `AVAILABLE` |
| Application | `SeatLockService` | Acquire, claim, confirm, release, release-by-booking use cases; orchestrates Redis filter + DB tx + lock cache updates |
| Application | `SeatExpiryWorker`, `InventoryReconciliationWorker` | Expire due locks; detect/reconcile counter drift and held allocations |
| Domain | `ShowSeat`, `SeatLock`, `SeatAllocation`, `SeatState`, `SeatLockStatus`, `SeatStateMachine` | Explicit allowed transitions; no state mutation without guard |
| Cache | `RedisSeatLockCache` | Lua placeholders keyed `seat:lock:{showId}:{seatId}` with value `lockId:ownerId`; acquire/release/refresh scripts; fail-closed when Redis unavailable |
| Persistence | `InventoryShowRepository`, `ShowSeatRepository` (JdbcClient/Spring JDBC), `SeatLockRepository` (JPA or JDBC), `SeatAllocationRepository` (JDBC), `InventoryEventRepository`, `OutboxRepository` | Critical statements executed via `NamedParameterJdbcTemplate`/`JdbcClient` for precise `FOR UPDATE`/conditional updates; no JPA dirty-checking on hot path |
| Messaging | `InventoryEventFactory`, `OutboxWriter` | `seat.locked`, `seat.released` events; audit rows in `inventory_events` |

### 8.2 Redis Lua contract

Key: `seat:lock:{showId}:{seatId}` (hash tag `{showId}` keeps the multi-key script on one Redis Cluster slot), value = `lockId:ownerId`, TTL = remaining DB lock TTL + 5 s margin (minimum 1 s). Scripts receive `KEYS = [seatKeys...]`, `ARGV = [lockId, ownerId, ttlMillis]`.

- **Acquire filter:** if any key exists → return `{ok: 0, conflictingSeatIds: [...]}` without setting any key; else `SET` all keys with `lockId:ownerId` and `PX ttlMillis` atomically → `{ok: 1}`. A conflict returns fast `409 SEAT_UNAVAILABLE`; Redis TTL is advisory and PostgreSQL remains authoritative if clocks/TTLs drift.
- **Release/cleanup:** compare-and-delete only when the stored value equals `lockId:ownerId` (`if GET(k) == expected then DEL(k)`), so a stale release cannot delete a newer lock's placeholder. Called best-effort after DB release/expiry/confirm commits; if Redis is down, keys expire naturally and a periodic cleanup CAS-deletes keys for terminal locks.
- **Fail-closed:** if Redis `EVAL` fails/times out before acquisition → `503 DEPENDENCY_UNAVAILABLE` with `Retry-After: 2`. Release, confirm, expiry and cancellation correctness never depend on Redis availability.

**Canonical row-lock order (deadlock prevention):** every inventory transaction that touches seats/locks first locks `inventory_shows` (`FOR UPDATE`), then `show_seats` in ascending `seat_id`, then `seat_locks` (ordered by `lock_id` if multiple), then `seat_allocations`. Acquire, claim, confirm, release, release-seats and expiry all follow this order, even when a step only needs to read the show row. Transactions are short and bounded by `lock_timeout` (2 s) / `statement_timeout` (3 s).

### 8.3 Initialization (`PUT /internal/v1/shows/{showId}/inventory`)

1. Canonicalize request (sorted seat/category arrays, decimal strings) + SHA-256 → `requestHash`.
2. Tx: insert `inventory_shows` with snapshots, `total_seats = seats.size`, `available_seats = total_seats`, `init_request_hash = requestHash`. On unique conflict load existing row: same hash → 200 `alreadyInitialized: true`; different hash → 409 `INVENTORY_INIT_CONFLICT`.
3. Batch insert `show_seats` (`AVAILABLE`, price from matching category pricing) and `inventory_events(INVENTORY_INITIALIZED)` in the same tx; any failure rolls back the inventory row. Accept only when `start_time > now()`. No Kafka event is required (synchronous contract).

### 8.4 Acquire lock (`POST /api/v1/seat-locks`)

1. Validate `showId`, 1–10 unique `seatIds`, `Idempotency-Key` (8–80 chars).
2. Load `inventory_shows`: 404 if missing; `status != ACTIVE` or `start_time <= now()` → 409 `SHOW_NOT_SELLABLE`; pre-check `show_seats` contains all requested seats (else 404 `SEAT_NOT_FOUND`).
3. **Idempotency pre-check:** find `seat_locks` by `(owner_user_id, idempotency_key)`. Same canonical `request_hash` → 200 replay of the original lock response (`Idempotency-Replayed: true`); different hash → 409 `IDEMPOTENCY_KEY_REUSED`. Stored seat price/label snapshot can be read from `seat_allocations`/lock audit or `inventory_events` payload; the original `seat_locks` row stores `seat_ids`, and response detail is reproduced from the `SEAT_LOCKED` audit event payload.
4. Generate `lockId`; execute Redis acquire filter. Redis error → 503; Redis conflict → 409 `SEAT_UNAVAILABLE` with `details.conflictingSeatIds`.
5. DB transaction (canonical order):
   - Lock `inventory_shows` row `FOR UPDATE`; re-check sellable and start time using DB `now()`.
   - Lock requested `show_seats` rows `ORDER BY seat_id FOR UPDATE`; require count = requested count.
   - A seat is lockable if `state IN ('AVAILABLE','RELEASED')`, or `state='LOCKED' AND lock_expires_at <= now()` (DB clock). For any expired held seat, lock its previous `seat_locks` row (it is due or released) and if still `ACTIVE/CLAIMED` mark it `EXPIRED`, bump version, insert `inventory_events(SEAT_ACQUIRED_FROM_EXPIRED)`; no `seat.released` is emitted for the old lock because availability did not increase. If any seat is not lockable → rollback; best-effort CAS-delete the Redis keys placed in step 4; return 409 `SEAT_UNAVAILABLE` with conflicting seat IDs.
   - Insert `seat_locks` (`status='ACTIVE'`, `booking_id NULL`, `seat_ids` canonical, `expires_at = now() + ttl`, request hash/key). Update seats to `LOCKED` with `lock_id`, `lock_owner_id`, `lock_expires_at`, `version+1`. Update `inventory_shows`: `available_seats -= n`, `availability_version += 1`. Insert `inventory_events(SEAT_LOCKED)` and outbox `seat.locked`.
   - Commit. A unique `(owner_user_id, idempotency_key)` conflict means a concurrent duplicate won: reload and resolve as replay (same hash) or 409 (different hash). CHECK failure on `available_seats` rolls back and alerts.
6. Best-effort refresh Redis TTL to DB-derived remaining expiry; return 201 `SeatLockResponse` (201 first execution, 200 on replay).

### 8.5 Claim (`POST /internal/v1/seat-locks/{lockId}/claim`)

- Read lock's `show_id`; in tx lock `inventory_shows` then `seat_locks` row `FOR UPDATE` (then verify seats if needed).
- 404 unknown; owner mismatch → 409 `LOCK_NOT_OWNED`; if `booking_id == bookingId` and status in (`CLAIMED`,`CONFIRMED`) → idempotent 200; if status is `RELEASED`/`EXPIRED` or `expires_at <= now()` or any seat no longer `LOCKED` with this lock → 410 `LOCK_EXPIRED` (or 409 `LOCK_STATE_INVALID` when not expired); if `booking_id` belongs to another booking → 409 `LOCK_ALREADY_CLAIMED`.
- Set `status='CLAIMED'`, `booking_id`, `version+1`; audit `inventory_events(SEAT_LOCK_CLAIMED)`; commit. Expiry is not extended; availability count is unchanged; no Kafka event (Booking emits `booking.created`).

### 8.6 Confirm (`POST /internal/v1/seat-locks/{lockId}/confirm`)

1. Tx canonical order: lock `inventory_shows`, seats `ORDER BY seat_id FOR UPDATE`, then `seat_locks` `FOR UPDATE`.
2. Validate ownership, `booking_id == bookingId`, and `seat_ids` set equality (else 409 `SEAT_MISMATCH`). If lock `CONFIRMED` for the same booking → 200 `alreadyConfirmed: true` with stored confirmation snapshot. If not `CLAIMED`/`ACTIVE` → 409 `LOCK_NOT_CLAIMED`/`LOCK_STATE_INVALID`.
3. **Strict expiry check with DB `now()`:** require `seat_locks.expires_at > now()` and every seat `state='LOCKED'`, `lock_id=:lockId`, `lock_owner_id=:owner`, `lock_expires_at > now()`. If expired → rollback and return 410 `LOCK_EXPIRED` (no grace period, no app-clock fallback). If any seat is not held by this lock → 409 `SEAT_NOT_HELD` (should be unreachable while lock row is valid because seat reassignment requires expiry; backstop).
4. Update seats: `state='BOOKED'`, `booking_id=:bookingId`, clear lock columns, `version+1`. Insert active `seat_allocations` rows (partial unique index backstop; violation rolls back). Set `seat_locks.status='CONFIRMED'`, `version+1`. Insert `inventory_events(SEAT_BOOKED)` per seat. Availability count is unchanged (seats were already subtracted at lock).
5. Commit; best-effort CAS-delete Redis keys. Return 200 `ConfirmResult` with seats snapshot and `confirmedAt`. No outbox event is emitted for confirmation: the booking confirmation event comes from booking-service, and search's available count does not change.

### 8.7 Release (`POST /internal/v1/seat-locks/{lockId}/release`)

- Tx canonical order: lock `inventory_shows`, seats `ORDER BY seat_id FOR UPDATE`, then `seat_locks` `FOR UPDATE`.
- 404 unknown; owner mismatch → 409 `LOCK_NOT_OWNED`. If lock `RELEASED` or `EXPIRED` → idempotent 200 `alreadyReleased: true` (status reported as existing). If caller supplies a null/other `bookingId` while lock is claimed by a booking → 409 `LOCK_CLAIMED_BY_OTHER`; release is allowed for the owning booking's failure/expiry path or an `ACTIVE` lock.
- Update still-held seats (`state='LOCKED' AND lock_id=:lockId`) to `RELEASED`, clear lock fields, `version+1`. If the lock is past `expires_at` at DB `now()`, set lock status `EXPIRED`; otherwise `RELEASED`. Increment `inventory_shows.available_seats` by released seat count and `availability_version += 1`; insert `inventory_events(SEAT_RELEASED)` + outbox `seat.released` with `reason` (`OWNER_RELEASE`, `BOOKING_FAILED`, `LOCK_EXPIRED`). Commit; best-effort CAS-delete Redis keys. Response status is `RELEASED` or `EXPIRED` (for an already-expired lock), `alreadyReleased=false|true`.

### 8.8 Release seats for confirmed booking (`POST /internal/v1/bookings/{bookingId}/release-seats`)

- Locate active `seat_allocations` by `booking_id` to get `show_id`/`lock_id` (404 `ALLOCATION_NOT_FOUND` if none ever existed). Tx canonical order: lock `inventory_shows` `FOR UPDATE`; if no active allocations remain → 200 `alreadyReleased: true, releasedSeatCount: 0`; lock seats `ORDER BY seat_id FOR UPDATE`, then active allocations `FOR UPDATE`.
- If `show_start_at <= now()` and reason is `CANCELLATION`/`ADMIN_RELEASE` → 409 `SHOW_ALREADY_STARTED` (booking-service enforces the 2-hour cutoff earlier; this is a backstop).
- Update active allocations `released_at=now(), release_reason=:reason`; update matching seats (`state='BOOKED' AND booking_id=:bookingId`) to `RELEASED`, clear `booking_id`, `version+1`. Increment `available_seats` by count and `availability_version += 1`; audit `SEAT_ALLOCATION_RELEASED`; outbox `seat.released` keyed by original `lock_id` with `bookingId`, `reason`, `releasedAt`, absolute `availableSeats`, `availabilityVersion`. Commit. Idempotent: repeat call finds no active allocations and returns `alreadyReleased: true`.

### 8.9 Expiry worker (`SeatExpiryWorker`, every 5–10 s, batches)

1. Select due lock IDs: `SELECT lock_id FROM seat_locks WHERE status IN ('ACTIVE','CLAIMED') AND expires_at <= now() ORDER BY expires_at LIMIT :batch` (index `ix_seat_locks_active_expiry`). Each lock is processed in its own short transaction; multi-instance workers are safe via row locks and re-checks (optional `SKIP LOCKED` candidate selection).
2. Per lock, tx canonical order: lock `inventory_shows`, seats `ORDER BY seat_id FOR UPDATE`, then `seat_locks` `FOR UPDATE`; re-check `status IN ('ACTIVE','CLAIMED')` and `expires_at <= now()` using DB time. If status became `CONFIRMED`/`RELEASED`/`EXPIRED` → skip. Update seats still `LOCKED` with this `lock_id` to `RELEASED` (clear lock fields, `version+1`); set lock `EXPIRED`; increment `available_seats` by released count and `availability_version += 1`; insert `inventory_events(SEAT_LOCK_EXPIRED)` + outbox `seat.released` (`reason=LOCK_EXPIRED`, `lockId`, `bookingId` if claimed, `showId`, absolute count/version). Commit; best-effort CAS-delete Redis keys.
3. Expiry never emits `booking.*` events; booking-service's expiry worker owns booking lifecycle and releases claimed locks via the release API (idempotent if inventory expiry already won).

**Race rules:** confirm, release, acquire, release-seats and expiry serialize on the `inventory_shows` parent row and then the lock/seat rows. If expiry commits first, confirm sees `EXPIRED`/past expiry → 410; if confirm commits first, expiry sees `CONFIRMED` and skips. Acquire of an expired-but-still-held seat transitions the old lock to `EXPIRED` inside the acquire tx and never emits a release for it, so availability counts remain consistent. Conditional predicates (`lock_id`, `state`, `version`) ensure stale workers cannot release a newer lock.

### 8.10 Reconciliation and invariants

- `InventoryReconciliationWorker` periodically recomputes `available_seats` from `show_seats` (`state IN ('AVAILABLE','RELEASED')`) for active shows; a mismatch logs/alerts and repairs the counter with `availability_version += 1` in a controlled tx.
- Verify no `BOOKED` seat lacks an active `seat_allocations` row and no active allocation lacks its `BOOKED` seat; alert/repair. Detect expired `LOCKED` seats with no due lock row and enqueue expiry.
- `inventory_events` is append-only audit; `outbox_events` is transport only.

### 8.11 Events

- `seat.locked`: emitted in the acquire tx with `showId`, `lockId`, `bookingId` if any (null at acquire), `seatIds`, `expiresAt`, and absolute `availableSeats` + `availabilityVersion` after the state change.
- `seat.released`: emitted in release/expiry/release-seats tx with `showId`, `lockId`, `bookingId?`, `seatIds`/count, `reason`, `releasedAt`, and absolute `availableSeats` + `availabilityVersion`. Because events carry absolute counts and a monotonically increasing `availabilityVersion` per show, search projection order does not matter.

### 8.12 Idempotency and authorization

- Public lock create idempotent by `(owner_user_id, idempotency_key)` + `request_hash`. Claim/confirm/release idempotent by `bookingId`/lock state. Release seats idempotent by booking allocations.
- Internal auth: service token scope `inventory:write`/`inventory:internal`; acting user from trusted request body/`X-Acting-User-Id` only for user-owned quote/release; public endpoints derive user from JWT.

---

## 9. Booking Service (`booking-service`) — Saga Orchestrator

### 9.1 Components

| Layer | Classes | Responsibility |
|---|---|---|
| Public API | `BookingController` | `POST /api/v1/bookings`, `GET /api/v1/bookings/{id}`, `GET /api/v1/bookings`, `POST /api/v1/bookings/{id}/cancel` |
| Internal API | `InternalBookingController` | `GET /internal/v1/bookings/{id}/payment-context` only (service auth) |
| Application services | `BookingCreationService`, `BookingCancellationService`, `BookingQueryService`, `BookingSagaOrchestrator`, `PaymentContextService` | Use cases and state coordination |
| Saga handlers | `LockClaimStep`, `ExpiryStep`, `ConfirmSeatsStep`, `ReleaseSeatsStep`, `RefundStep`, `CancelBookingStep` | Idempotent individual Saga steps invoked by event handlers/workers |
| Scheduling | `BookingExpiryWorker` (15 s), `BookingSagaRecoveryWorker` (5–10 s) | Find due bookings/sagas, acquire lease, dispatch steps |
| Domain | `Booking` aggregate, `BookingSeat`, `BookingStatus`, `BookingStateMachine`, `BookingSaga`, `SagaState`, `SagaStateMachine` | Guarded transitions; domain methods record history |
| Persistence | `BookingRepository`, `BookingSeatRepository`, `BookingHistoryRepository`, `BookingSagaRepository` (CAS updates) | JPA + native/`@Modifying` conditional updates for CAS |
| Clients | `InventoryBookingClient` (quote, claim, confirm, release, release-seats), `PaymentClient` (payment by booking status, internal refund) | Feign + Resilience4j; idempotent request keys |
| Messaging | `BookingEventFactory`, `PaymentOutcomeConsumer`, `BookingOutboxRelay` | Produce `booking.created`, `booking.confirmed`, `booking.cancelled`, `booking.expired`, `booking.failed`, `notification.requested`; consume `payment.initiated/success/failed/refunded` (group `booking-saga`) |

**State machines**

- Booking: `PENDING → CONFIRMED | FAILED | CANCELLED | EXPIRED`; `CONFIRMED → REFUND_PENDING`; `REFUND_PENDING → REFUNDED`. Normal terminal states: `CANCELLED`, `FAILED`, `EXPIRED`, `REFUNDED`. Guarded late-capture exception: a verified captured payment for a non-pending booking transitions `EXPIRED | FAILED | CANCELLED → REFUND_PENDING` (then `REFUNDED`); no other transition leaves a terminal state. No `CONFIRMED` from any state except `PENDING` before expiry and only after inventory confirm succeeds.
- Saga state: as in architecture §5.2. `booking_sagas` row is created with every booking in same tx (`AWAITING_LOCK_CLAIM`). All Saga transitions use `UPDATE booking_sagas SET state=:next, version=version+1, ... WHERE booking_id=:id AND state=:expected AND version=:expectedVersion` (affected rows = 1) inside a tx that also updates booking/history/outbox as applicable.

**Invariant:** every external side effect corresponds to a persisted saga/booking state before or after the call, and each external command is idempotent with deterministic keys (`claim:{bookingId}`, `confirm:{bookingId}`, release by `bookingId`, refund `auto-refund:{bookingId}` or `cancel-refund:{bookingId}`). If a remote call outcome is unknown, the recovery worker re-drives or queries authoritative state; never assume success.

### 9.2 Create booking (`POST /api/v1/bookings`)

1. Validate `showId`, `seatIds` (1–10 unique), `lockId`, `Idempotency-Key`.
2. Idempotency pre-check: find by `(userId, idempotency_key)`. Same hash → 200 current booking representation + `Idempotency-Replayed: true`; different hash → 409 `IDEMPOTENCY_KEY_REUSED`.
3. Call inventory `GET /internal/v1/seat-locks/{lockId}/quote` with `X-Acting-User-Id` and `showId`/`seatIds`. Map inventory errors: 404 → `LOCK_NOT_FOUND`; 409 → `LOCK_NOT_OWNED` etc; 410 → `LOCK_EXPIRED`; downtime → 503 `INVENTORY_UNAVAILABLE`. Quote gives authoritative seats, prices, total, currency, expiry, show start, display snapshot. Never accept amount from client.
4. Local tx: re-check idempotency lookup; insert `bookings` (`PENDING`, snapshot, `expires_at = quote.expiresAt`, `payment_id NULL`, `lock_claimed=false`), `booking_seats`, `booking_history(PENDING)`, `booking_sagas(AWAITING_LOCK_CLAIM)`, outbox `booking.created`; commit. Unique `(user_id, idempotency_key)` conflict → retry replay path.
5. Synchronously call inventory `POST /internal/v1/seat-locks/{lockId}/claim` with `{bookingId, userId, showId, seatIds}`.
   - **Success 200:** new tx update booking `lock_claimed=true` (CAS version), saga `AWAITING_LOCK_CLAIM → AWAITING_PAYMENT`; history note; return 201 `BookingResponse`. By the time the client receives 201 the claim is complete; if a duplicate create arrives before this tx commits, idempotency replay returns the current booking and Payment Service's `payment-context` still rejects payment until `lock_claimed=true` (`payable = status=PENDING && lock_claimed && now() < expires_at`).
   - **Definitive rejection 409/410:** new tx mark booking `FAILED` (failure code `LOCK_NOT_OWNED`/`LOCK_ALREADY_CLAIMED`/`LOCK_EXPIRED`/`LOCK_REJECTED`), history, saga `FAILED`; outbox `booking.failed` only (no `booking.expired`); return mapped 409/410. No payment can occur because `lock_claimed=false` keeps the booking non-payable.
   - **Timeout/5xx/unknown:** leave booking `PENDING`, saga `AWAITING_LOCK_CLAIM`, history note; return 201 `BookingResponse` with `status=PENDING` (client polls `GET /bookings/{id}`). The recovery worker resolves the claim; on definitive rejection it marks the booking `FAILED` with no payment possible (`lock_claimed=false`).

**Recovery for `AWAITING_LOCK_CLAIM`:** lease saga; call claim (idempotent). On success persist `lock_claimed=true` and saga `AWAITING_PAYMENT`. On definitive `410 LOCK_EXPIRED`/4xx mark booking `FAILED` (`failure_code=LOCK_EXPIRED` or mapped code) and saga `FAILED`, outbox `booking.failed`; `FAILED` is used for all pre-claim rejections (`EXPIRED` is reserved for PENDING bookings that passed claim and were not paid before expiry). On 404 → `FAILED` (`LOCK_NOT_FOUND`). Retry transient errors with backoff.

### 9.3 Payment context (`GET /internal/v1/bookings/{id}/payment-context`)

- Load booking; 404 if missing. Compute with DB `now()`: `payable = status == PENDING && lock_claimed && now() < expires_at`; `notPayableReason` enum (`NOT_PENDING`, `LOCK_NOT_CLAIMED`, `EXPIRED`). Return owner `userId`, `showId`, `totalAmount`, `currency`, `expiresAt`, `showStartAt`, `payable`.
- Called only by payment-service with service token. Never returns contact or secrets. No caching required in DB; payment-service may cache `booking.created` context non-authoritatively.

### 9.4 Payment outcome consumers (`PaymentOutcomeConsumer`, group `booking-saga`)

All listeners insert `(eventId, "booking-saga")` via `InboxGuard` in the same transaction as state changes; duplicates are acknowledged without reprocessing. Stale/out-of-order events are ignored by state guards (and still marked processed). Offset is acknowledged only after commit.

**`payment.initiated`**

- If booking is `PENDING` and saga is `AWAITING_PAYMENT`: in one tx set `bookings.payment_id`, saga `PAYMENT_INITIATED` (`payment_id` saved), bump versions; no outbox. If saga is already `PAYMENT_INITIATED` or further along, or booking is terminal, no-op.

**`payment.success`**

1. Load booking/saga and apply one of these cases in a local tx:
   - **Booking `PENDING` and `now() < expires_at` and `lock_claimed=true`** (saga `AWAITING_PAYMENT` or `PAYMENT_INITIATED`; also repair `AWAITING_LOCK_CLAIM` only if `lock_claimed` is already true): set `payment_id`, saga `CONFIRMING_SEATS`, history; commit; execute `ConfirmSeatsStep` immediately (the recovery worker takes over if the process crashes or the call fails).
   - **Booking `PENDING` but `now() >= expires_at`:** strict rule — never confirm. Tx: set `payment_id`, booking `PENDING → REFUND_PENDING` (reason `LATE_PAYMENT_AFTER_EXPIRY`), saga `REFUNDING`, history, outbox `booking.expired` (`newStatus: REFUND_PENDING`) + `notification.requested(REFUND_IN_PROGRESS, dedupeKey=refund-in-progress:{bookingId})`; commit; run `RefundStep` (which also releases the lock idempotently).
   - **Booking `EXPIRED`, `FAILED` or `CANCELLED`:** late capture compensation. Tx: set `payment_id`, CAS booking → `REFUND_PENDING` (history reason `LATE_PAYMENT_AFTER_{status}`), saga → `REFUNDING`, outbox `notification.requested(REFUND_IN_PROGRESS)`; commit. Do not re-emit `booking.expired`/`booking.cancelled`; `RefundStep` ensures any held lock is released (idempotent) and requests the full refund.
   - **Booking already `CONFIRMED`, `REFUND_PENDING` or `REFUNDED`:** idempotent no-op (duplicate success; no second confirmation or refund request).
2. If the transaction fails transiently, the Kafka offset is not committed; retry/DLQ applies. Reaction to `payment.refunded` completes the money return.

**`payment.failed`**

- If booking is `PENDING`, `now() < expires_at`, and saga is `AWAITING_PAYMENT`/`PAYMENT_INITIATED`/`RELEASING_SEATS`: in a tx CAS saga `→ RELEASING_SEATS` (booking stays `PENDING` until seats are released), commit, then run `ReleaseSeatsStep` for booking failure. `ReleaseSeatsStep` calls inventory release with `bookingId` and reason `BOOKING_FAILED`; after the idempotent release succeeds, a tx CASes booking `PENDING → FAILED` (`failure_code=PAYMENT_FAILED`), saga → `FAILED`, history, outbox `booking.failed` + `notification.requested(PAYMENT_FAILED, dedupeKey=payment-failed:{bookingId})`; commit. If release fails transiently, recovery retries with the same idempotent release; meanwhile no second payment can be created for this booking because a payment row already exists (`409 PAYMENT_ALREADY_EXISTS`), and if `expires_at` passes before release completes the strict expiry path applies (the booking can never be confirmed).
- If booking is no longer `PENDING` (expired, cancelled, confirmed, terminal) → idempotent no-op (expiry/confirmation won the race; a definitive failed payment never confirms).

**`payment.refunded`**

- Consume only a full-refund outcome for the booking's expected amount and matching `paymentId` (partial `ADMIN_PARTIAL` refunds with `fullRefund=false` do not change booking status or Saga; they may be logged/audited only).
- If saga is `REFUNDING` and booking is `REFUND_PENDING`: tx CAS booking → `REFUNDED`, saga → `COMPENSATED`, history, outbox `notification.requested(REFUND_COMPLETED, dedupeKey=refund-completed:{bookingId})`; commit (ack).
- If saga is `CANCELLING` and booking is `REFUND_PENDING` (confirmed-booking cancellation): tx CAS booking → `REFUNDED`, saga → `CANCELLED_COMPLETE`, history, outbox `notification.requested(REFUND_COMPLETED)`; commit.
- If booking is already `REFUNDED` (duplicate/lost-ack replay) → no-op. If state/payment/refund linkage or amount does not match → ack, record sanitized error metric, alert; never mark `REFUNDED` on partial or mismatched evidence.

### 9.5 Expiry worker (`BookingExpiryWorker`, every 15 s)

1. Select up to a batch of `bookings` where `status='PENDING' AND expires_at <= now()` (ordered by `expires_at`; row-lock each booking with `FOR UPDATE SKIP LOCKED` or per-booking tx).
2. Per booking, load booking + saga in a tx. If status is no longer `PENDING`, skip. Never call inventory confirm from this worker.
3. **Saga `AWAITING_LOCK_CLAIM`:** no payment can have been initiated via valid context (claim not complete). Tx: booking `PENDING → EXPIRED`, saga `EXPIRING`, history, outbox `booking.expired` (`reason=LOCK_EXPIRY`); commit. Execute `ExpiryStep`: call inventory release lock idempotently (`reasonCode=BOOKING_EXPIRED`), then tx saga `EXPIRING → EXPIRED`.
4. **Saga `AWAITING_PAYMENT` or `PAYMENT_INITIATED`:** if a `payment_id` is known (or always attempt one bounded lookup), call payment-service `GET /internal/v1/payments/by-booking/{bookingId}/status` with short timeout (e.g. 800 ms), fail conservative:
   - **Payment reports `SUCCEEDED`** (captured; includes refund-pending states treated as captured): at expiry we never confirm. Tx: booking `PENDING → REFUND_PENDING` (reason `LATE_CAPTURE_AT_EXPIRY`), saga `REFUNDING`, history, outbox `booking.expired` (`newStatus: REFUND_PENDING`) + `notification.requested(REFUND_IN_PROGRESS)`; commit. Execute `RefundStep` (release lock idempotently, then request full refund `auto-refund:{bookingId}`). On `payment.refunded` the consumer moves booking to `REFUNDED`, saga `COMPENSATED`.
   - **Payment reports `FAILED`/no payment, `PENDING`/`UNKNOWN`, or lookup unavailable:** proceed with strict expiration. Tx: booking `PENDING → EXPIRED`, saga `EXPIRING`, history, outbox `booking.expired` (`reason=PAYMENT_TIMEOUT`/`EXPIRY`); commit. Execute `ExpiryStep` (release lock via `POST /internal/v1/seat-locks/{lockId}/release` with `{userId, bookingId, reasonCode: BOOKING_EXPIRED}`; idempotent if already released/expired), then tx saga `EXPIRING → EXPIRED`. A later `payment.success` triggers `EXPIRED → REFUND_PENDING` late-capture compensation and refund.
5. Each stage uses a short tx; if the process crashes after marking `EXPIRING`, recovery worker's `ExpiryStep` reruns idempotently. `booking.expired` is emitted at most once per booking by the expiry transition (late-capture compensation does not re-emit it).

### 9.6 Confirm seats step (`ConfirmSeatsStep`)

- Input `bookingId`; load booking + saga; require saga `CONFIRMING_SEATS` and (for this step) payment captured. If booking is already `CONFIRMED`/`REFUND_PENDING`/`REFUNDED` → no-op/ensure Saga state.
- If booking is not `PENDING` (e.g., expiry or cancel won the race) or `now() >= expires_at`: **never call confirm**. Tx: if booking state permits transition to `REFUND_PENDING` (including `PENDING`, `EXPIRED`, `FAILED`, `CANCELLED`), CAS status → `REFUND_PENDING`, saga → `REFUNDING`, history; include `booking.expired` outbox only when transitioning from `PENDING` past expiry (otherwise no duplicate lifecycle event); outbox `notification.requested(REFUND_IN_PROGRESS)`; commit; run `RefundStep` (ensure lock release first).
- Otherwise (`PENDING`, `now() < expires_at`): call inventory `POST /internal/v1/seat-locks/{lockId}/confirm` with `{bookingId, userId, showId, seatIds}` (idempotent, `Idempotency-Key: confirm:{bookingId}`).
  - **200 (including `alreadyConfirmed`):** tx CAS booking `PENDING → CONFIRMED` (`confirmed_at=now()`), history, saga → `COMPLETED`, outbox `booking.confirmed`; commit. Notification consumes `booking.confirmed`; no `notification.requested` is emitted for confirmation.
  - **410 `LOCK_EXPIRED` or 409 `SEAT_NOT_HELD`/`LOCK_*` due to expiry/state:** captured money cannot be confirmed. Tx: booking `PENDING → REFUND_PENDING` (reason `SEAT_CONFIRMATION_FAILED`), saga → `REFUNDING`, history, outbox `booking.expired` (`newStatus: REFUND_PENDING`, `reason=CONFIRMATION_REJECTED`) + `notification.requested(REFUND_IN_PROGRESS)`; commit. Execute `RefundStep`, which first calls inventory release lock with `reasonCode=CONFIRMATION_REJECTED` (idempotent/no-op if lock already expired/released) then requests full refund.
  - **Transient timeout/5xx:** keep booking `PENDING`, saga `CONFIRMING_SEATS`; recovery retries with backoff. Each retry re-checks `expires_at`; once expired it follows the strict refund branch above.

### 9.7 Release seats step and cancellation (`BookingCancellationService`)

**`ReleaseSeatsStep` (Saga `RELEASING_SEATS`, payment failed or claim cleanup):** call inventory release lock `POST /internal/v1/seat-locks/{lockId}/release` with `{userId, bookingId, reasonCode: BOOKING_FAILED}`; on 200/no-op, finalize in tx: booking `PENDING → FAILED` (if still PENDING), saga `RELEASING_SEATS → FAILED`, history, outbox `booking.failed` + `notification.requested(PAYMENT_FAILED)`; commit. If release call transiently fails, keep Saga state and retry with backoff.

**Cancel `PENDING` booking (owner or ADMIN):**

1. Check ownership (`booking.userId == actor.userId` or ADMIN), else 404/403 per API. Tx lock booking: if `PENDING`, CAS to `CANCELLED` (`cancelled_at=now()`), history, saga → `CANCELLING`, outbox `booking.cancelled` (`newStatus: CANCELLED`, `refundRequired: false`); commit. If already `CANCELLED`/`REFUNDED` → 200 idempotent; `REFUND_PENDING` → 202 (refund in progress); other states are not cancellable (409/422 per below).
2. Run pending-cancel cleanup: call inventory release lock (`POST /internal/v1/seat-locks/{lockId}/release` with `{userId, bookingId, reasonCode: CANCELLATION}`; idempotent; if the lock is unclaimed/claimed it releases held seats). On success, tx: if booking remains `CANCELLED` and saga `CANCELLING`, set saga `CANCELLED_COMPLETE`; commit. If the release call fails transiently, the API still returns 200 `CANCELLED` (booking is durably cancelled and can never be confirmed because payment context requires `PENDING`), history notes the pending cleanup, and the recovery worker/expiry worker retry the same idempotent release; DB expiry remains the backstop.
3. **Late payment:** if `payment.success` arrives for a `CANCELLED` booking, the consumer transitions `CANCELLED → REFUND_PENDING`, saga → `REFUNDING` (even if previously `CANCELLED_COMPLETE` — late-capture compensation is the only permitted re-open of a terminal Saga), ensures lock release, requests `auto-refund:{bookingId}`, then `payment.refunded` moves booking `REFUNDED`, saga `COMPENSATED`, notifies `REFUND_COMPLETED`. No second `booking.cancelled` event is emitted.

**Cancel `CONFIRMED` booking (owner or ADMIN):**

1. In tx lock booking; require `now() < show_start_at - 2h` using DB `now()` (equal/after cutoff → 422 `CANCELLATION_WINDOW_CLOSED`).
2. If `CONFIRMED`: CAS to `REFUND_PENDING`, history, saga `COMPLETED → CANCELLING`, outbox `booking.cancelled` (`previousStatus: CONFIRMED`, `newStatus: REFUND_PENDING`, `refundRequired: true`, `refundAmount: total_amount`); commit; return 202 `BookingResponse` (`REFUND_PENDING`).
3. `CancelBookingStep` (run immediately and by recovery):
   - Call inventory `POST /internal/v1/bookings/{bookingId}/release-seats` with `{reasonCode: CANCELLATION}` (idempotent). 409 `SHOW_ALREADY_STARTED` (unexpected due to cutoff check) → `MANUAL_REVIEW`/alert; 5xx/timeout → retry.
   - Determine `paymentId` from `bookings.payment_id` (or payment-service by-booking lookup if null). Call payment-service `POST /internal/v1/payments/{paymentId}/refunds` with `{bookingId, amount: total_amount, currency, reasonCode: CUSTOMER_CANCEL/ADMIN_CANCEL, reason, requestedBy: SAGA}` and `Idempotency-Key: cancel-refund:{bookingId}`. Accepted (202/200) → persist `refund_id`/leave saga `CANCELLING`; transient failure/503 → retry with same key; permanent 4xx (amount mismatch, not refundable, no captured payment) → `MANUAL_REVIEW` + alert.
   - Wait for `payment.refunded` consumer; on full refund booking `REFUND_PENDING → REFUNDED`, saga → `CANCELLED_COMPLETE`, outbox `notification.requested(REFUND_COMPLETED)`; commit. Never mark `REFUNDED` on acceptance alone.
4. If booking is already `REFUND_PENDING` → 202 (retry recovery); `CANCELLED`/`REFUNDED` → 200 idempotent; `FAILED`/`EXPIRED` → 409 `INVALID_STATE`; cutoff elapsed → 422.

### 9.8 Recovery worker (`BookingSagaRecoveryWorker`, every 5–10 s)

- Candidate selection: non-terminal, actionable Saga states (`AWAITING_LOCK_CLAIM`, `CONFIRMING_SEATS`, `RELEASING_SEATS`, `EXPIRING`, `REFUNDING`, `CANCELLING`) with `next_retry_at <= now()` and (`lease_until IS NULL OR lease_until <= now()`); `AWAITING_PAYMENT`/`PAYMENT_INITIATED` are event/expiry-driven and not polled for side effects. Claim row with `FOR UPDATE SKIP LOCKED`, set `lease_owner`, `lease_until=now()+30s`, increment `attempts` in a short tx; commit.
- Dispatch outside the claim tx; step finalization uses CAS on `(state, version)` and clears lease. Do not hold the lease/tx across remote calls.
- Step mapping:
  - `AWAITING_LOCK_CLAIM`: retry inventory claim. Success → booking `lock_claimed=true`, saga `AWAITING_PAYMENT`. Definitive 410/404/409 → booking `FAILED` (`failure_code=LOCK_EXPIRED/LOCK_REJECTED`), saga `FAILED`, history, outbox `booking.failed`; commit. Transient → retry.
  - `CONFIRMING_SEATS`: `ConfirmSeatsStep`.
  - `RELEASING_SEATS`: `ReleaseSeatsStep` (release then booking `FAILED`, saga `FAILED`, outbox `booking.failed` + notification payment failed).
  - `EXPIRING`: ensure lock release; finalize saga `EXPIRED` (if a captured payment is discovered during recovery, switch to `REFUNDING`: booking `EXPIRED → REFUND_PENDING`, refund).
  - `REFUNDING`: ensure lock release; resolve payment by booking if needed (`paymentId`, amount/currency should equal booking total); if payment status already `REFUNDED` and booking `REFUND_PENDING` → finalize booking `REFUNDED`, saga `COMPENSATED`, outbox `notification.requested(REFUND_COMPLETED)` (lost-event safety); otherwise call internal refund with `Idempotency-Key: auto-refund:{bookingId}` (amount = booking total, reasonCode `LOCK_EXPIRED`/`LATE_CAPTURE`/`CONFIRMATION_REJECTED` per history/failure); accepted → keep waiting for `payment.refunded`; no payment found/not refundable → `MANUAL_REVIEW`.
  - `CANCELLING`: branch on booking status. If `REFUND_PENDING` (confirmed cancellation): run `CancelBookingStep` (release-seats then `cancel-refund:{bookingId}`, or check payment already `REFUNDED` to finalize). If booking is `CANCELLED` (unpaid pending cancellation): call lock release; on success saga `CANCELLED_COMPLETE`. If a late `payment.success` changed the booking to `REFUND_PENDING`, the consumer has already moved the saga to `REFUNDING` in the same tx and requested `auto-refund:{bookingId}`; recovery re-reads state and skips the stale `CANCELLING` step.
- Failure handling: transient failures set `last_error` (sanitized), `next_retry_at = now() + backoff` (5 s, 10 s, 30 s, 2 min, 10 min + jitter), clear lease. After max attempts (8–10; `CONFIRMING_SEATS`/`REFUNDING` may use 12) → saga `MANUAL_REVIEW`, alert with correlation/booking ID, clear lease; operator/runbook can requeue to `CONFIRMING_SEATS`/`REFUNDING`/`CANCELLING` as appropriate. `MANUAL_REVIEW` never means success.

### 9.9 Query APIs and history

- `GET /bookings/{id}`: owner or ADMIN; load booking, seats, history ordered by `occurred_at`; compute `cancellationAllowed = (status==PENDING) || (status==CONFIRMED && now() < show_start_at - 2h)`; compute `refundableAmount` from own state: `REFUND_PENDING`/`REFUNDED` → `total_amount`, `CONFIRMED` before cutoff → `total_amount` (estimated cancellation refund), otherwise null/zero. Return history entries with reason codes; never expose other users' data.
- `GET /bookings`: validate `status`, date range (`from <= to`), ADMIN-only `userId` filter; non-admin always filtered to own `user_id`; sort allowlist `createdAt asc|desc`; page size capped 100; JPA/JPQL repository query with join to seats for count only as needed (avoid N+1 via fetch/aggregate).
- Payment context endpoint as §9.3. Booking list/detail don't call other services (snapshots suffice).

### 9.10 Events produced (outbox, same tx as state)

| Event | Trigger | Payload highlights |
|---|---|---|
| `booking.created` | Booking row inserted `PENDING` | bookingId, userId, showId, lockId, seatIds, totalAmount, currency, status, expiresAt, showStartAt, createdAt |
| `booking.confirmed` | Booking CAS to `CONFIRMED` | bookingId, userId, showId, paymentId, seats[{seatId,seatLabel,category,price}], totalAmount, currency, movieTitle, theatreName, screenName, cityName, showStartAt, confirmedAt, ticketNumber |
| `booking.cancelled` | Cancel accepted (`PENDING→CANCELLED` or `CONFIRMED→REFUND_PENDING`) | bookingId, userId, showId, previousStatus, newStatus, cancelledBy, reasonCode, refundRequired, refundAmount, currency, cancelledAt |
| `booking.expired` | `PENDING→EXPIRED` or `PENDING→REFUND_PENDING` at expiry/confirm rejection | bookingId, userId, showId, previousStatus, newStatus (`EXPIRED`/`REFUND_PENDING`), reason, lockReleased?, expiredAt |
| `booking.failed` | Claim rejected or payment failed/released | bookingId, userId, showId, failureCode, failedAt, paymentId? |
| `notification.requested` | Payment failed; refund in progress (late capture/confirm failure); refund completed | recipientUserId, templateKey (`PAYMENT_FAILED`/`REFUND_IN_PROGRESS`/`REFUND_COMPLETED`), channels, variables (bookingId, amount, currency, failureCode/reasonCode/movieTitle), dedupeKey (`payment-failed:{bookingId}`, `refund-in-progress:{bookingId}`, `refund-completed:{bookingId}`), priority, requestedAt |

Notification Service consumes `booking.confirmed`, `booking.cancelled`, `booking.expired` for lifecycle emails (templates `BOOKING_CONFIRMED`, `BOOKING_CANCELLED`, `BOOKING_EXPIRED`) and `notification.requested` for payment/refund messages. Booking Service therefore does **not** emit `notification.requested` for confirmation/cancellation/expiry to avoid duplicate messages. `notification.requested` is keyed by `recipientUserId`.

### 9.11 Database alignment notes

`booking_sagas.state` includes all states used above (`AWAITING_LOCK_CLAIM`, `AWAITING_PAYMENT`, `PAYMENT_INITIATED`, `CONFIRMING_SEATS`, `RELEASING_SEATS`, `EXPIRING`, `EXPIRED`, `REFUNDING`, `COMPENSATED`, `COMPLETED`, `CANCELLING`, `CANCELLED_COMPLETE`, `FAILED`, `MANUAL_REVIEW`). `bookings.lock_claimed` is set after claim and used by payment context. `booking_history` records all transitions with actor `SYSTEM`/`PAYMENT_EVENT`/`USER`/`ADMIN` and correlation ID. Late-capture transitions (`EXPIRED`/`FAILED`/`CANCELLED → REFUND_PENDING`) are deliberate, guarded exceptions to the initial state diagram and must be reflected in `BookingStateMachine`. No extra columns are required beyond the defined schema.

---

## 10. Payment Service (`payment-service`)

### 10.1 Components

| Layer | Classes | Responsibility |
|---|---|---|
| Public API | `PaymentController` (`POST /api/v1/payments`, `GET /api/v1/payments/{id}`, `POST /api/v1/payments/webhooks`, `POST /api/v1/payments/{id}/refunds`) | Request validation, raw webhook bytes, auth rules |
| Internal API | `InternalPaymentController` | `GET /internal/v1/payments/by-booking/{bookingId}/status`, `POST /internal/v1/payments/{paymentId}/refunds` |
| Application | `PaymentInitiationService`, `PaymentQueryService`, `WebhookProcessingService`, `RefundService`, `PaymentReconciliationService`, `PaymentOutcomeService` | State transitions, idempotency, transaction boundaries |
| Provider port | `PaymentProviderPort` (`createIntent`, `queryPayment`, `refund`, `queryRefund`, `verifyWebhook`) + `SandboxPaymentProviderAdapter` | External provider abstraction; sandbox simulates outcomes/timeouts; stores no card data; uses idempotency keys |
| Domain | `Payment`, `PaymentAttempt`, `Refund`, `WebhookEvent`, `PaymentStatus`, `RefundStatus`, `PaymentStateMachine` | Guarded transitions; refund totals derived |
| Persistence | `PaymentRepository` (with `findByBookingIdForUpdate`), `PaymentAttemptRepository`, `RefundRepository`, `WebhookEventRepository` | JPA; pessimistic row lock on payment for refunds; optimistic `@Version` plus conditional updates |
| Clients | `BookingContextClient` (`GET /internal/v1/bookings/{bookingId}/payment-context`) | Feign + circuit breaker; authoritative amount/owner/payable check |
| Messaging | `PaymentEventFactory`, `BookingCreatedConsumer` (group `payment-service-booking-context`, optional cache), `PaymentSagaOutboxRelay` | Emit `payment.initiated`, `payment.success`, `payment.failed`, `payment.refunded`, rare `notification.requested` via outbox |
| Scheduling | `PaymentReconciliationWorker` (e.g. every 30–60 s), `WebhookRetryWorker` (e.g. every 30 s), `RefundReconciliationWorker` | Resolve `UNKNOWN`/stale pending payments and `PROCESSING`/`REQUESTED` refunds, retry stored webhook events |

**Idempotency:** `payments` unique `(user_id, idempotency_key)` + `request_hash` (hash of `bookingId, paymentMethodTokenHash, provider`; never store raw token); `payment_attempts` unique `(payment_id, attempt_no)` and `(provider, idempotency_key)`; `refunds.idempotency_key` unique; `webhook_events` unique `(provider, provider_event_id)`. The client `Idempotency-Key` is stored on payment; provider idempotency key is `pay:{paymentId}` (used in all provider attempts for that payment). Deterministic diagnostic `paymentMethodFingerprint = SHA-256(provider + ":" + paymentMethodToken)` truncated/stored hex; raw token only passed to provider adapter and discarded.

### 10.2 Initiate payment (`POST /api/v1/payments`)

1. Validate body (`bookingId`, opaque `paymentMethodToken` 8–512 chars, optional allowlisted `provider`) and require `Idempotency-Key`. Actor comes from JWT.
2. Idempotency check by `(user_id, idempotency_key)`: same `request_hash` → 200 existing `PaymentResponse` + `Idempotency-Replayed: true` (if the prior attempt failed with known-not-sent provider unavailability and payment is still `PENDING`, the call may re-run step 5 using a new attempt row and the same provider key); different hash → 409 `IDEMPOTENCY_KEY_REUSED`.
3. Call booking-service `GET /internal/v1/bookings/{bookingId}/payment-context` (short timeout + circuit breaker). Errors: 404 → 404 `BOOKING_NOT_FOUND`; `context.userId != actor.userId` → 403 `ACCESS_DENIED`; `payable=false` → 409 `BOOKING_NOT_PAYABLE`; dependency failure → 503 `BOOKING_SERVICE_UNAVAILABLE` without creating a payment. The response is authoritative for `amount`, `currency`, `expiresAt`, `userId`; the client never supplies amount or currency.
4. Tx 1: insert `payments` (`PENDING`, amount/currency from context, provider, fingerprint, idempotency key, request hash, `expires_at`), insert `payment_attempts` attempt 1 (`INITIATED`), append outbox `payment.initiated`; commit. If `booking_id` unique conflict occurs: load existing payment — same user/key/hash means concurrent duplicate (return 200/409 `IDEMPOTENCY_REQUEST_IN_PROGRESS` if still initiating; safe replay otherwise); different key for the same booking → 409 `PAYMENT_ALREADY_EXISTS`.
5. Call `PaymentProviderPort.createIntent(paymentId, amount, currency, token, idempotencyKey="pay:{paymentId}", expiresAt)` outside any DB tx; token is never logged or persisted. Timeout is bounded (e.g., 3 s). Apply result in Tx 2 by locking the payment/attempt:
   - **Intent created, payment pending:** set `provider_payment_ref`, attempt status `PENDING` with provider request/payment refs; payment stays `PENDING`; append outbox `payment.initiated` only if not already emitted in Tx 1 (do not duplicate). Return 202 `PaymentResponse` with `status=PENDING` and `nextAction`.
   - **Synchronous definitive capture in provider response:** apply the same outcome logic as a verified `payment.captured` event in Tx 2: payment `PENDING → SUCCEEDED`, attempt `SUCCEEDED`, outbox `payment.success`; return 202 with `status=SUCCEEDED` (no further action).
   - **Definitive decline:** set payment `FAILED`, attempt `FAILED`, failure code/message; append outbox `payment.failed`; return 202 `PaymentResponse` with `status=FAILED`, `failureCode` (API spec allows this synchronous failure response; no `nextAction`).
   - **Timeout/5xx/ambiguous outcome after send:** set payment `UNKNOWN`, attempt `UNKNOWN`, failure code `PROVIDER_TIMEOUT`/`AMBIGUOUS`; do **not** emit `payment.failed` (not definitive); return 202 with `status=UNKNOWN`. Reconciliation resolves it.
   - **Known not sent (connection refused/DNS before request):** mark attempt `FAILED` (`PROVIDER_UNAVAILABLE`), leave payment `PENDING` (no provider ref), return 503 `PROVIDER_UNAVAILABLE`. Retrying with the same `Idempotency-Key` creates a new attempt (`pay:{paymentId}` reused at the provider) and retries.
6. All provider retries use provider idempotency key `pay:{paymentId}` so the provider creates at most one charge. Each call is recorded as a `payment_attempts` row with incrementing `attempt_no`. The client's `paymentMethodToken` is never stored; only the provider-scoped SHA-256 fingerprint is stored.

### 10.3 Webhook processing (`POST /api/v1/payments/webhooks`)

1. Read raw request bytes and headers before JSON parsing. Verify `X-Provider-Signature` = hex HMAC-SHA256 over `X-Provider-Timestamp + "." + rawBody` with constant-time comparison; reject missing/invalid signature or timestamp outside ±300 s with 401 `INVALID_SIGNATURE`/`STALE_SIGNATURE` (no persistence). Parse JSON after signature verification; malformed/unknown event type → 400.
2. Derive `providerEventId` from `X-Provider-Event-Id` (must match body `eventId` if both present) and compute `payloadHash`. Allowed event types: `payment.captured`, `payment.failed`, `refund.succeeded`, `refund.failed`.
3. **Phase 1 — durable receive (Tx 1):** insert `webhook_events` (`RECEIVED`, provider, provider_event_id, type, payload, payload hash, received_at) using unique `(provider, provider_event_id)`. On conflict load existing row; if `PROCESSED` or `IGNORED` → return 200 `{received:true}` (idempotent duplicate). Commit.
4. **Phase 2 — process (Tx 2):** lock webhook row `FOR UPDATE`; re-check status (`PROCESSED`/`IGNORED` → return 200). Call `PaymentOutcomeService.apply(event)` which resolves references and applies the guarded state transition + outbox in the same tx:
   - Unknown payment/refund reference, amount/currency mismatch, event for an already-final conflicting state, or contradictory event → mark webhook `IGNORED` with structured `failure_reason`, commit; return 200 `{received:true, ignored:true}` (log sanitized metric; mismatch raises alert).
   - Successfully applied (or recognized idempotent duplicate of already-applied event) → mark `PROCESSED`, set `processed_at=now()`, commit; return 200 `{received:true}`.
   - Transient failure (DB unavailable/deadlock) → rollback Tx 2; optionally mark the existing row `FAILED` in a new short tx with sanitized reason; return 503 so provider retries. `WebhookRetryWorker` also polls `RECEIVED`/`FAILED` rows and reruns Phase 2 outside the request path, updating to `PROCESSED`/`IGNORED`.
5. `PaymentOutcomeService.apply` rules:
   - **`payment.captured`:** find payment by `(provider, provider_payment_ref)`; verify amount/currency equal the payment. If payment is `PENDING` or `UNKNOWN` → set `SUCCEEDED`, `captured_at=now()`, clear failure; update matching attempt to `SUCCEEDED`; outbox `payment.success`. If already `SUCCEEDED`/refund states → idempotent no-op. If payment is `FAILED` and the capture is verified → allow correction `FAILED → SUCCEEDED` (money was really captured; outbox `payment.success` lets Booking run late-capture refund); this is the only transition out of `FAILED`.
   - **`payment.failed`:** only if payment is `PENDING`/`UNKNOWN`; set `FAILED` with sanitized failure code/message, update attempt to `FAILED`; outbox `payment.failed`. If payment is already `SUCCEEDED`/refund states → ignore stale/contradictory failure (no downgrade). Already `FAILED` → no-op. "Pending" or non-definitive statuses from the provider are not accepted as `payment.failed`.
   - **`refund.succeeded`:** find refund by provider refund ref (or `(provider, provider_payment_ref)`/payment linkage); verify amount/currency match the stored refund. If already `SUCCEEDED` → no-op. Otherwise (from `REQUESTED`/`PROCESSING`, and as a correction from `FAILED` if provider truth confirms) set refund `SUCCEEDED`, `completed_at=now()`, lock payment and add to `refunded_amount` (guard: never exceed `payment.amount`; mismatch → ignore/alert). Set payment status to `REFUNDED` if `refunded_amount == amount`, else `PARTIALLY_REFUNDED`; outbox `payment.refunded` with `fullRefund`, `paymentStatus`, refund/booking IDs, amount/currency, `refundType`, `reasonCode`, `refundedAt`.
   - **`refund.failed`:** if refund is `REQUESTED`/`PROCESSING` → set `FAILED`, sanitized failure; derive payment status back to `SUCCEEDED` when `refunded_amount == 0`, else `PARTIALLY_REFUNDED` (there is at most one pending refund per payment). No `payment.refunded` event is emitted; Booking's Saga recovery observes a failed refund via the next internal refund call and escalates to `MANUAL_REVIEW`/ops. Already final refund → no-op.
6. Every applied transition writes its outbox row in the same transaction as the webhook/payment update. Duplicate webhooks cannot emit duplicate outbox rows because the second processing sees the event already `PROCESSED` or the state already at target.

### 10.4 Refunds (`RefundService` — automatic Saga and admin partial)

**Request validation and idempotency:** require `Idempotency-Key`; look up `refunds` by `idempotency_key`. Same payment/booking/amount/type/reason → return existing `RefundResponse` (200 replay or 202 current status); different payload → 409 `IDEMPOTENCY_KEY_REUSED`. Public endpoint requires `ADMIN`; internal endpoint requires service token + `requestedBy=SAGA`.

**Tx 1 — reserve refund amount under row lock:**

1. `SELECT ... FROM payments WHERE id=:paymentId FOR UPDATE`; require payment exists and booking matches request. Allowed payment status for a new refund: `SUCCEEDED`, `PARTIALLY_REFUNDED` (and `REFUND_PENDING` only if existing pending refund is this same idempotency key replay; otherwise reject with `REFUND_IN_PROGRESS`). `PENDING`/`UNKNOWN`/`FAILED` → 409 `PAYMENT_NOT_REFUNDABLE`; `REFUNDED` → 409 `REFUND_EXCEEDS_CAPTURED_AMOUNT` or `PAYMENT_NOT_REFUNDABLE`.
2. Compute `pendingRefundSum` over `refunds` for this payment with status `REQUESTED`/`PROCESSING`. Baseline: at most one pending refund per payment → if `pendingRefundSum > 0` return 409 `REFUND_IN_PROGRESS`.
3. `available = payment.amount - payment.refunded_amount - pendingRefundSum`; if request `amount > available` → 409 `REFUND_EXCEEDS_CAPTURED_AMOUNT`. For internal Saga refunds require `amount == payment.amount` and currency match (full refund only; mismatch → 409 `REFUND_AMOUNT_MISMATCH`). Public admin refunds permit partial amounts with scale ≤2 and reason/allowlisted reasonCode.
4. Insert `refunds` (`REQUESTED`, `refund_type=AUTO_COMPENSATION|CANCELLATION|ADMIN_PARTIAL`, amount/currency, reason, requested_by, idempotency key, booking_id) and update payment `status='REFUND_PENDING'`, `version+1` (if it was `PARTIALLY_REFUNDED`, record previous derived status via totals; totals remain the source of truth). Commit.

**Provider call (outside tx):** call `refund(providerPaymentRef, refundId, amount, currency, idempotencyKey="refund:{refundId}", reasonCode)`.

- **Accepted / processing:** Tx 2 lock refund + payment: set refund `PROCESSING`, `provider_refund_ref`, `provider_requested_at=now()` (unless outcome already final); return 202 `RefundResponse` (`PROCESSING`). If provider reports immediate success, apply `refund.succeeded` outcome in the same tx (provider ref, refund SUCCEEDED, payment totals/status, outbox `payment.refunded`) and return 202 with `SUCCEEDED`.
- **Definitive rejection:** Tx 2 set refund `FAILED`, failure code/message; payment status back to `SUCCEEDED` if `refunded_amount == 0` else `PARTIALLY_REFUNDED`; return 202 with status `FAILED` (caller/Saga escalates to manual review; no `payment.refunded`).
- **Transient/ambiguous failure (timeout/5xx):** request may have reached provider → leave refund `PROCESSING` (or keep `REQUESTED` then mark `PROCESSING` to show in-flight) and return 202 `PROCESSING`; reconciliation retries with the same provider idempotency key. **Known not sent (connection refused):** leave refund `REQUESTED`; return 503 `PROVIDER_UNAVAILABLE`; caller retry or background worker reattempts with the same keys.

**Retry/reconciliation and idempotency:** `RefundReconciliationWorker` polls refunds in `REQUESTED`/`PROCESSING` whose `updated_at` is older than a threshold (e.g., 30 s; backoff by age) and calls `refund`/`queryRefund` with the same provider idempotency key. Definitive results go through `PaymentOutcomeService` outcome logic in a tx (refund state, payment totals/status, outbox `payment.refunded` on success). If provider is still processing, leave `PROCESSING`; alert on age/backlog. Repeated internal refund requests with the same idempotency key return the existing refund: `PROCESSING`/`SUCCEEDED` as replay; `FAILED` → 409 `REFUND_FAILED` so Saga escalates to `MANUAL_REVIEW` (ops may issue a new admin refund with a new key if policy allows). Payment status derivation after any refund terminal event: `refunded_amount == amount` → `REFUNDED`; `refunded_amount > 0` → `PARTIALLY_REFUNDED`; `refunded_amount == 0` → `SUCCEEDED` (only after the pending refund fails/reverts). `REFUND_PENDING` is used only while a refund is `REQUESTED`/`PROCESSING`.

### 10.5 Reconciliation and internal APIs

- **`PaymentReconciliationWorker`** (every 30–60 s): finds `payments` in `UNKNOWN` or `PENDING` with `created_at`/`updated_at` older than 2 minutes (batch, ordered); calls provider `queryPayment(providerPaymentRef, idempotencyKey="pay:{paymentId}")`. A definitive captured/failed result is applied via the same outcome logic as webhooks in one tx (guards prevent double outbox); still pending keeps `UNKNOWN`/`PENDING` with backoff; amount/currency mismatch alerts and does not mutate.
- **`WebhookRetryWorker`** (every 30 s): claims `webhook_events` in `RECEIVED`/`FAILED` older than threshold with `FOR UPDATE SKIP LOCKED`, reruns `PaymentOutcomeService.apply`, updates to `PROCESSED`/`IGNORED` (or leaves `FAILED` with updated reason). Bounded retries/age alert.
- **`GET /internal/v1/payments/by-booking/{bookingId}/status`:** service auth; 404 `PAYMENT_NOT_FOUND` if none; returns `{bookingId, paymentId, status, amount, currency, refundedAmount, capturedAt, refunds:[{refundId,status,amount,refundType,createdAt,completedAt?}]}` (never provider secrets/tokens).
- **`POST /internal/v1/payments/{paymentId}/refunds`:** service auth; body `{bookingId, amount, currency, reasonCode, reason, requestedBy:"SAGA"}`; verifies payment belongs to booking and amount/currency match; type derived from reasonCode (`CANCELLATION` for customer/admin cancel, `AUTO_COMPENSATION` for late capture/confirm failure/expiry); requires `Idempotency-Key` (`cancel-refund:{bookingId}` or `auto-refund:{bookingId}`); returns 200/202 `RefundResponse`; errors 404, 409 (`REFUND_AMOUNT_MISMATCH`, `PAYMENT_NOT_REFUNDABLE`, `REFUND_IN_PROGRESS`, `REFUND_EXCEEDS_CAPTURED_AMOUNT`, `REFUND_FAILED`), 503.
- **`POST /api/v1/payments/{id}/refunds` (ADMIN):** same service with partial amount allowed, `refund_type=ADMIN_PARTIAL`, requested_by_type `ADMIN`, idempotency key from header; 202/200 `RefundResponse`; 409/400 as above. Admin partial refunds affect payment status (`PARTIALLY_REFUNDED`/`REFUNDED` if fully refunded) but do not change booking status by themselves; if a booking cancellation Saga later needs a full refund after a partial admin refund, available amount may be insufficient → `REFUND_AMOUNT_MISMATCH`/`REFUND_EXCEEDS_CAPTURED_AMOUNT` → Saga `MANUAL_REVIEW` (documented operational edge).
- **`GET /api/v1/payments/{id}`:** owner or ADMIN; returns `PaymentResponse` fields only (no secrets); includes `refundedAmount` and safe provider/payment refs. `GET` never triggers provider calls (read local DB).
- **`BookingCreatedConsumer` (Redis context cache):** group `payment-service-booking-context`; consumes `booking.created` and stores `pay:ctx:{bookingId}` = `{userId, showId, amount, currency, expiresAt}` with TTL = until expiresAt + small margin. It is a non-authoritative fast-fail/optimization only; initiation still calls booking-service `payment-context` synchronously before creating a payment. Cache failure is ignored.

### 10.6 Payment state machine and idempotency implementation

- `PaymentStateMachine` allowed transitions: `PENDING → SUCCEEDED|FAILED|UNKNOWN`; `UNKNOWN → SUCCEEDED|FAILED` (a pending query leaves it unchanged); `FAILED → SUCCEEDED` only via verified late capture; `SUCCEEDED → REFUND_PENDING|PARTIALLY_REFUNDED|REFUNDED`; `REFUND_PENDING → SUCCEEDED|PARTIALLY_REFUNDED|REFUNDED`; `PARTIALLY_REFUNDED → REFUND_PENDING|REFUNDED`; `REFUNDED` terminal (duplicate capture/refund events are no-ops; further refunds rejected).
- Transitions use conditional SQL (`UPDATE payments SET status=:next, ..., version=version+1 WHERE id=:id AND status=:expected AND version=:expectedVersion` or equivalent JPA with explicit expected status under `@Version`); zero affected rows triggers reload and idempotent no-op vs conflict decision. Refund amount reservation always holds the `payments` row lock (`FOR UPDATE`); DB checks `refunded_amount BETWEEN 0 AND amount` and unique refund idempotency keys are backstops.
- Outbox emission is tied to the transition: first creation `PENDING` → `payment.initiated` (exactly once in Tx 1); transition to `SUCCEEDED` when previously non-succeeded → `payment.success`; `PENDING/UNKNOWN → FAILED` → `payment.failed`; refund `SUCCEEDED` → `payment.refunded`. Idempotent duplicates detect the already-target state and do not append another outbox row.

---

## 11. Notification Service (`notification-service`)

### 11.1 Components

| Layer | Classes | Responsibility |
|---|---|---|
| Consumer | `NotificationCommandConsumer` (`booking.confirmed`, `booking.cancelled`, `booking.expired`, `notification.requested`; group `notification-service`) | Inbox dedupe + persist notification intent rows per channel; no external send inside Kafka listener tx |
| Application | `NotificationIngressService`, `TemplateRenderer`, `NotificationQueryService` (optional read API not required), `NotificationDispatchService` | Template allowlist, dedupe keys, row creation, dispatch state machine |
| Sender | `NotificationSenderPort` + `EmailSenderAdapter`/`SmsSenderAdapter` (sandbox/log/SMTP abstraction), `NotificationSenderWorker` | Claim due rows with lease/`SKIP LOCKED`, resolve recipient contact via user-service, render, send outside DB tx, mark result |
| Persistence | `NotificationRepository`, `ProcessedEventRepository` | `notifications`, inbox |
| Client | `UserContactClient` (`GET /internal/v1/users/{userId}/contact`) | Service token, short timeout, no caching of contact in notification DB; circuit breaker; contact not logged |
| Config | `TemplateRegistry` (`@ConfigurationProperties` or YAML map) | Template keys → subject/body patterns, allowed channels, dedupe strategy |

### 11.2 Ingress mapping

- Listener receives the event envelope, validates `schemaVersion` is supported and required fields exist, and ignores unknown event types with a log.
- In one local transaction: `InboxGuard.tryMark(eventId, "notification-service")`; if duplicate, skip. Map the event to template(s) using the allowlist below (baseline channels: `EMAIL` only; `SMS` supported by schema/adapters but disabled in configuration for MVP). Create one `notifications` row per enabled channel with `status='PENDING'`.
- Dedupe keys (stable across producer retries; unique `(dedupe_key, channel)`):
  - `booking.confirmed` → template `BOOKING_CONFIRMED`, dedupe `booking-confirmed:{bookingId}`
  - `booking.cancelled` → `BOOKING_CANCELLED`, dedupe `booking-cancelled:{bookingId}`
  - `booking.expired` → `BOOKING_EXPIRED`, dedupe `booking-expired:{bookingId}`
  - `notification.requested` → validate `templateKey` against the allowlist, `recipientUserId` present, `dedupeKey` present/allowlisted prefix and ≤160 chars (e.g., `payment-failed:{bookingId}`, `refund-in-progress:{bookingId}`, `refund-completed:{bookingId}`), and whitelist variables per template; compute a fallback deterministic dedupe key only if the producer omitted it (e.g., `templateKey:bookingId`).
- Stored `template_variables` contain only non-sensitive display values (bookingId, amount, currency, movie/theatre/screen names, show time, seat labels, ticket/booking reference, refund amount, reason/failure code). No contact data, tokens, card data or full user profiles are stored or logged.
- Insert rows with `ON CONFLICT (dedupe_key, channel) DO NOTHING`; store `source_event_id`, `source_event_type`, `template_key`, `channel`, `dedupe_key`, variables. Commit; Kafka offset is acknowledged only after commit. Any failure rolls back the inbox mark so the event is reprocessed.
- No external provider call occurs in the Kafka listener; this keeps listener latency bounded by the short DB transaction.

### 11.3 Sender worker (`NotificationSenderWorker`, every 2–5 s, batches)

1. **Claim:** select due rows where (`status IN ('PENDING','FAILED') AND next_attempt_at <= now()`) OR (`status='SENDING' AND lease_until <= now()`), ordered by `next_attempt_at`, `FOR UPDATE SKIP LOCKED LIMIT :batch`; set `status='SENDING'`, `lease_owner=instanceId`, `lease_until=now()+30s`, `attempts=attempts+1`, `updated_at=now()`; commit. Expired leases make crashed sends reclaimable; `SENDING` without an expired lease is never double-claimed.
2. **Resolve contact:** call user-service `GET /internal/v1/users/{userId}/contact` with a short timeout/circuit breaker outside the claim tx; contact is held only in memory during send and never logged. 404/user missing → `SUPPRESSED`; optional contact missing for SMS → `SUPPRESSED`; transient failure → `FAILED` with `last_error='CONTACT_UNAVAILABLE'` and backoff.
3. **Render:** look up template by `template_key`/channel in `TemplateRegistry`; render with escaped variables. Missing or invalid template is an application error: mark `FAILED` with a non-retryable error code, clear lease, emit alert/metric (`notification_template_error`); do not loop forever.
4. **Send outside DB tx:** call `NotificationSenderPort.send(channel, contact, renderedMessage, idempotencyKey="notif:{notificationId}")`. Provider timeout is bounded; idempotency key lets the sandbox/provider suppress duplicates.
5. **Record result:** on success, tx verify row is still `SENDING` for this lease owner; set `SENT`, `sent_at=now()`, `provider_message_id`, clear lease/last_error, `version+1`. On transient failure, set `FAILED`, `last_error` sanitized, `next_attempt_at = now() + backoff(attempts)` (e.g., 10 s, 30 s, 2 min, 10 min, 30 min), clear lease; at `attempts >= 5` leave `FAILED` with `next_attempt_at` far in the future and emit `notification_dead` alert for ops resend (there is no Kafka DLQ because the Kafka transaction already committed the intent row).
6. Lease expiry during a slow send can cause at-least-once duplicate send; the provider idempotency key and dedupe rows reduce this window. Never mark `SENT` without provider acceptance.

### 11.4 Templates (baseline allowlist)

| `templateKey` | Source event | Channels (MVP) | Key variables |
|---|---|---|---|
| `BOOKING_CONFIRMED` | `booking.confirmed` | EMAIL | bookingId, movieTitle, theatreName, screenName, cityName, startTime, seats, totalAmount, currency, ticketNumber |
| `BOOKING_CANCELLED` | `booking.cancelled` | EMAIL | bookingId, movieTitle, theatreName, startTime, newStatus, refundAmount, refundRequired |
| `BOOKING_EXPIRED` | `booking.expired` | EMAIL | bookingId, movieTitle, theatreName, startTime, newStatus, reason |
| `PAYMENT_FAILED` | `notification.requested` | EMAIL | bookingId, movieTitle, amount, currency, failureCode |
| `REFUND_IN_PROGRESS` | `notification.requested` | EMAIL | bookingId, movieTitle, refundAmount, currency, reasonCode |
| `REFUND_COMPLETED` | `notification.requested` | EMAIL | bookingId, movieTitle, refundAmount, currency, reasonCode |

Inbound validation allows only these template keys and their whitelisted variables; unexpected variables are dropped/rejected. Renderer HTML-escapes values; templates are owned by notification-service and are not user-supplied. Contact resolution happens at send time only. `BOOKING_REMINDER` may be added later through `notification.requested` but is not required for MVP.

---

## 12. Security, Observability and Cross-Service Mechanics (Implementation Detail)

### 12.1 JWT and service auth

- `user-service` holds the RSA signing key pair (from secret manager/config, never committed), exposes `/.well-known/jwks.json` (routed/available internally to Gateway and services; API spec §2.6), and rotates keys with `kid` while keeping old public keys during token TTL. Access tokens: RS256, 15 min TTL, `sub=userId`, `roles`, `token_version`, `jti`, `iss`, `aud=bookmyshow-api`.
- API Gateway validates signature/expiry/issuer/audience using JWKS lazily cached; downstream services validate the same JWT again (zero-trust), map roles to authorities, and enforce `@PreAuthorize`. Ownership checks live in application services (e.g., booking owner, payment owner, booking resource visibility), returning 404 for non-visible resources where API spec requires non-enumerability.
- **Service tokens (proposed):** `user-service` also exposes an internal OAuth2 client-credentials token endpoint (`POST /oauth2/token`, not routed by the public Gateway; Spring Authorization Server or equivalent). Each calling service authenticates with client credentials from config; issued tokens are short-lived (2–5 min), RS256-signed with the same JWKS, carry `aud=<target-service>` and operation `scope` (e.g., `booking:payment-context`, `inventory:internal:write`, `user:contact:read`). Target services validate issuer/signature/audience/scope; Feign interceptors cache tokens per target/scope until near expiry and fetch a new one on 401. mTLS is optional infrastructure hardening, not a replacement for scope checks.
- Internal `/internal/**` paths are never exposed through Gateway routes; services listen on cluster network only. Sensitive internal responses (`contact`) set `Cache-Control: no-store` and are never logged.

### 12.2 Feign clients and error mapping

- Per-service Feign interfaces: `MovieValidationClient`/`MovieSnapshotClient` (show→movie), `TheatreLayoutClient` (show→theatre), `InventoryInitClient` (show→inventory), `InventoryBookingClient` (booking→inventory), `PaymentClient`/`BookingContextClient` (booking↔payment), `UserContactClient` (notification→user). Each service owns its request/response DTO records; no shared DTO JARs.
- Error decoding: map remote 4xx JSON code/status/details into typed `RemoteClientException` so callers can branch (410 vs 409 vs 404); 5xx/timeouts/circuit-open → `DependencyUnavailableException`. Never return raw downstream bodies or stack traces to public callers; map to standard error envelope.
- Resilience4j per client: connect timeout ~1 s, read timeout per operation (payment-context/quote 800 ms–1 s, inventory confirm/claim ~1.5–2 s, refund request ~2 s), TimeLimiter slightly below read timeout, circuit breaker and bounded semaphore bulkhead. Retries only for GET and idempotent operations with stable idempotency keys; no retry on 4xx validation/business errors and **never retry inside an open DB transaction**.
- Propagation: `Authorization` service token, `X-Correlation-Id`, MDC context; `X-Acting-User-Id` only on internal APIs whose contract defines it (inventory quote/release) and set from validated state, never from client input.

### 12.3 Outbox and inbox implementation

- Outbox table entity maps `outbox_events` (including `correlation_id`, `causation_id`). `OutboxWriter.append(aggregateType, aggregateId, topic, eventKey, eventType, schemaVersion, payload, correlationId, causationId)` generates `eventId`, serializes payload with Jackson (money as decimal strings), writes the row in the caller's transaction. `producer` name and `schemaVersion` are service constants.
- `OutboxRelay`: `@Scheduled(fixedDelay=250–500ms)`; selects due rows where `status IN ('PENDING','FAILED') AND next_attempt_at <= now()` ordered by `next_attempt_at, created_at` `FOR UPDATE SKIP LOCKED LIMIT 100`. For each row it builds the full envelope (`eventId`=id, `eventType`, `schemaVersion`, `occurredAt`=created_at, `aggregateType`, `aggregateId`, `correlationId`, `causationId`, `producer`, `partitionKey`=event_key, `payload`) and calls `KafkaTemplate.send(topic, eventKey, envelope)` waiting up to a bounded timeout for broker ack. On ack it marks `PUBLISHED`, `published_at=now()`, clears `last_error`; on failure it sets `FAILED`, increments `attempts`, sets `next_attempt_at` with capped exponential backoff + jitter, stores sanitized `last_error`. A broker ack followed by a crash before DB mark causes a duplicate publish, tolerated by consumers.
- Kafka producer config: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection<=5`, bounded delivery timeout; headers carry envelope metadata + traceparent. Consumer config: allowlisted trusted packages / explicit JSON types, `auto.offset.reset=earliest` for new groups, max poll records/interval sized for DB-only listeners; manual/record ack only after listener transaction commits. Slow external work (email send, provider calls) is never done in a listener transaction.
- Retry/DLQ: `@RetryableTopic` non-blocking retry topics per retry profile; after retries a `DeadLetterPublishingRecoverer` sends to `<topic>.dlq` with original headers and failure metadata; alerts on DLQ depth. Unknown `schemaVersion` > supported is non-retryable → DLQ immediately.
- Inbox: `ProcessedEvent` entity with composite key `(eventId, consumerGroup)`; `InboxGuard.tryMark` performs insert in the same transaction as business changes. Duplicate key means skip business work and acknowledge. Any exception rolls back both state and mark; offset remains uncommitted and Kafka redelivers. Retention purge must exceed maximum replay window (e.g., 90 days).

### 12.4 Testing design (Phase 2+, not executed now)

| Level | Scope |
|---|---|
| Unit | State machines (booking, payment, seat, Saga), guards, cancellation cutoff, refund amount/derivation, canonical idempotency hashing, template rendering/validation, webhook signature verification |
| Integration (Testcontainers) | PostgreSQL + Flyway per service: inventory concurrency (N parallel same-seat/overlapping-set locks, all-or-nothing, confirm vs expiry, late-expiry acquire, partial unique allocation, idempotent replay, Redis down fail-closed); booking Saga handlers with WireMock inventory/payment and real DB CAS/leases; payment webhook duplicate/out-of-order/signature, refund cap concurrency, UNKNOWN reconciliation, provider timeout left UNKNOWN; outbox atomic write + relay crash; inbox duplicate consumers |
| Contract | OpenAPI schema validation and examples; Kafka contract tests validating producer JSON/headers/schemaVersion against consumer records; Feign contract tests with WireMock |
| E2E (Compose) | Happy path booking→payment→confirm→notification; lock expiry; payment failure releases lock; late payment after expiry refunded (never confirmed); cancel CONFIRMED >2h before show → refund + notifications; cancel inside 2h → 422; cancel PENDING → CANCELLED; Redis outage blocks lock creation with 503 but release/confirm unaffected; Kafka outage accumulates outbox then drains; search index lag/reconcile |
| Non-functional | Load test inventory lock contention and 10k virtual users browsing; assert no double booking and p99 targets from HLD; chaos kills pods during confirm/refund/outbox mark; observability checks for metrics/alerts |

### 12.5 Implementation sequencing (after approval)

1. Parent POM + `infrastructure/` Compose (PostgreSQL, Redis, Kafka, Elasticsearch, Jaeger, Prometheus/Grafana) + discovery/config servers.
2. `user-service` (Flyway, JWKS, refresh/token flows, client-credentials) → `api-gateway` (routes, JWT, RBAC, rate limits, correlation).
3. `movie-service`, `theatre-service`, `show-service` (+ outbox) and `search-service` (indexers, search APIs, rebuild job).
4. `inventory-service` (Redis Lua, JDBC transactions, expiry/reconciliation, concurrency integration tests) — quality gate before booking work.
5. `booking-service` (Saga state machines, workers, inventory adapters, outbox/inbox).
6. `payment-service` (provider port/sandbox, webhooks, refunds, reconciliation) and end-to-end Saga wiring.
7. `notification-service` (+ email sandbox, sender worker); complete async flows.
8. Resilience4j tuning, dashboards/alerts, security review, E2E/load/chaos tests, runbooks.

### 12.6 Open LLD-level items requiring approval

1. Service-token mechanism: OAuth2 client-credentials endpoint on user-service (proposed) vs mTLS-only internal calls.
2. Refund definitive-failure handling: escalate to `MANUAL_REVIEW`/ops ticket rather than unlimited automatic retries (proposed).
3. Notification SMTP/SMS: EMAIL-only sandbox adapter in MVP, SMS support deferred behind the existing schema/channel abstraction (proposed).
4. Admin partial refund before cancellation: such a partial refund can reduce the refundable balance and block a later full cancellation refund into `MANUAL_REVIEW`; confirm whether admin partial refunds are in MVP scope or should be deferred.
