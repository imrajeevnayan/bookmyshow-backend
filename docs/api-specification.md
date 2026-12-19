# API Specification

| Field | Value |
|---|---|
| Status | **Proposed — awaiting approval** |
| Version | 1.0 (REST `/api/v1`) |
| Style | REST, JSON, Jakarta Bean Validation, OpenAPI 3.1 generated/maintained per service |
| Related | [HLD.md](HLD.md) · [LLD.md](LLD.md) · [kafka-event-design.md](kafka-event-design.md) |

---

## 1. Conventions

### 1.1 Base URL and headers

- Public base URL: `https://api.bookmyshow.local` (via API Gateway). All paths below are relative to it.
- Internal base URLs: `http://<service>:<port>/internal/v1/**`, reachable only inside the cluster, never routed by the Gateway.

| Header | Direction | Required | Notes |
|---|---|---|---|
| `Authorization: Bearer <accessToken>` | Request | Protected endpoints | RS256 JWT, 15-minute TTL |
| `Content-Type: application/json` | Request | Requests with a body | `multipart/form-data` not used in MVP |
| `Accept: application/json` | Request | Recommended | Errors are always JSON |
| `X-Correlation-Id` | Request/Response | Optional request; always returned | UUID; Gateway generates if absent/invalid |
| `Idempotency-Key` | Request | Required on `POST /seat-locks`, `POST /bookings`, `POST /payments`, `POST /payments/{id}/refunds` | 8–80 visible ASCII characters; unique per user/endpoint |
| `Idempotency-Replayed: true` | Response | On idempotent replay | Returned with HTTP 200 and the original response body |
| `If-Match` | Request | `PUT /movies/{id}`, `PUT /screens/{id}/layout` | ETag value from the last read, e.g. `"v3"` |
| `ETag` | Response | Movie and screen-layout reads/updates | `"v<version>"` |
| `X-Provider-Signature`, `X-Provider-Timestamp`, `X-Provider-Event-Id` | Request | Payment webhook only | HMAC-SHA256 provider signature over `timestamp + "." + rawBody` |

Identity (`X-User-Id`) is derived from the JWT in each service; client-supplied identity headers are stripped at the Gateway.

### 1.2 Idempotency semantics

1. First successful request commits state + stored idempotency metadata `(ownerId, key, requestHash)` and returns 201/202.
2. A replay with the same key and same canonical request hash returns **200** with the stored/original representation and `Idempotency-Replayed: true`.
3. Same key with a different request hash → `409 IDEMPOTENCY_KEY_REUSED`.
4. Concurrent duplicate while the first is still in flight → `409 IDEMPOTENCY_REQUEST_IN_PROGRESS` (or 425) with `Retry-After: 1`; client retries with the same key.
5. Missing/invalid key → `400 IDEMPOTENCY_KEY_REQUIRED` / `400 VALIDATION_FAILED`.

### 1.3 Standard error envelope

All errors (Gateway, validation, security, domain) use:

```json
{
  "timestamp": "2026-12-17T10:15:30.123Z",
  "status": 409,
  "code": "SEAT_UNAVAILABLE",
  "message": "One or more selected seats are no longer available.",
  "correlationId": "b0e7d5a1-...",
  "path": "/api/v1/seat-locks",
  "fieldErrors": [
    {"field": "seatIds", "message": "must contain between 1 and 10 items"}
  ],
  "details": {
    "conflictingSeatIds": ["seat-uuid-1"]
  }
}
```

- `fieldErrors` is present only for validation errors; `details` only when structured context helps.
- No stack traces, SQL, class names, tokens, emails or phone numbers in responses or logs.
- Common codes: `VALIDATION_FAILED` (400), `UNAUTHENTICATED` (401), `INVALID_SIGNATURE` (401), `ACCESS_DENIED` (403), `RESOURCE_NOT_FOUND` (404), `METHOD_NOT_ALLOWED` (405), `CONFLICT` (409), `IDEMPOTENCY_KEY_REUSED` (409), `IDEMPOTENCY_REQUEST_IN_PROGRESS` (409), `IDEMPOTENCY_KEY_REQUIRED` (400), `RATE_LIMIT_EXCEEDED` (429, with `Retry-After`), `DEPENDENCY_UNAVAILABLE` (503, with `Retry-After`), `INTERNAL_ERROR` (500).

### 1.4 Pagination, sorting, filtering

- Query parameters: `page` (0-based, default 0, min 0), `size` (default 20, max 100; search may cap at 50), `sort=<field>,<asc|desc>`.
- Unknown sort fields/unsupported direction → `400 INVALID_SORT_FIELD`; invalid date/enum filters → `400 VALIDATION_FAILED`; page beyond result set → empty `content`.
- Standard page response:

```json
{
  "content": [],
  "page": 0,
  "size": 20,
  "totalElements": 0,
  "totalPages": 0,
  "first": true,
  "last": true
}
```

- Money is serialized as a decimal string (`"450.00"`) with ISO currency (`"INR"`); timestamps are ISO-8601 UTC (`Z`).
- Public IDs are UUID strings. Responses never expose JPA entities or internal-only fields (`lock_owner_id`, `version` of seat rows, other users' data).

### 1.5 Authorization matrix (summary)

| Route group | Anonymous | CUSTOMER | ADMIN |
|---|---|---|---|
| Register/login/refresh; public GET movies/theatres/shows/seats/search; payment webhook | Yes | Yes | Yes |
| `GET /users/me`, seat-lock create/delete (own), bookings (own), payments (own), cancellation (own) | No | Yes | Yes |
| `POST/PUT /movies`, `POST /theatres`, screen/layout admin, `POST /shows`, `POST /payments/{id}/refunds` | No | No | Yes |

Ownership is enforced in application services: another user's booking/payment/lock is reported as `404 RESOURCE_NOT_FOUND` (avoid ID enumeration).

---

## 2. User Service

### 2.1 `POST /api/v1/users/register` — Register customer

| Property | Value |
|---|---|
| Auth | Public role; `/users/register` is forwarded by Gateway on the public login route (no existing access token) |
| Headers | `Content-Type: application/json`, `X-Correlation-Id?` |
| Request DTO `RegisterRequest` | `email` (string, valid email, ≤320, required); `password` (string, 10–128, at least one letter and one digit, required); `fullName` (string, 2–120, required, no control chars); `phone` (string, E.164 `^\+[1-9]\d{7,14}$`, optional) |
| Response 201 `UserResponse` | `id` UUID, `email`, `fullName`, `phone?`, `roles` (`["CUSTOMER"]`), `status` (`ACTIVE`), `emailVerified` (false), `createdAt` |
| Errors | 400 `VALIDATION_FAILED`; 409 `EMAIL_ALREADY_REGISTERED` / `PHONE_ALREADY_REGISTERED`; 429 `RATE_LIMIT_EXCEEDED` (10/min/IP); 503 `DEPENDENCY_UNAVAILABLE` |
| Behavior | Normalize email (trim/lowercase) and phone (E.164); hash password with Argon2id; insert `users` + `user_roles(CUSTOMER)` in one transaction. Never return password hash. Email verification is out of MVP scope. |

### 2.2 `POST /api/v1/users/login` — Authenticate

| Property | Value |
|---|---|
| Auth | Public route through Gateway |
| Request DTO `LoginRequest` | `email` (valid email, required); `password` (string, 1–128, required) |
| Response 200 `TokenResponse` | `accessToken` (JWT string), `tokenType` (`Bearer`), `expiresIn` (900 seconds), `refreshToken` (opaque string), `refreshExpiresIn` (604800 seconds), `user` (`UserResponse`) |
| Errors | 400 `VALIDATION_FAILED`; 401 `INVALID_CREDENTIALS` (same for unknown email and wrong password; dummy hash verification for unknown users to reduce timing leak); 423 `ACCOUNT_LOCKED` (temporary lock via `locked_until`, Retry-After); 403 `ACCOUNT_DISABLED`; 429 `RATE_LIMIT_EXCEEDED` (5/min/IP + 10/min/email) |
| Behavior | Increment failed attempts in DB; lock for 15 minutes after 5 consecutive failures; reset on success. Issue access JWT + new refresh-token family/token (hash stored, raw token only in response). Update `last_login_at`. |

### 2.3 `POST /api/v1/users/refresh` — Rotate refresh token *(supporting auth API)*

| Property | Value |
|---|---|
| Auth | Public route (refresh token in body) |
| Request DTO `RefreshRequest` | `refreshToken` (string, required, length 32–512) |
| Response 200 | `TokenResponse` (new access token + new rotated refresh token) |
| Errors | 400 `VALIDATION_FAILED`; 401 `INVALID_REFRESH_TOKEN` (unknown, expired or revoked; reuse of a rotated token also revokes the whole family); 403 `ACCOUNT_DISABLED`; 429 rate limited |
| Behavior | Hash lookup in `refresh_tokens`; row lock; if active and not expired, mark rotated/revoked, insert replacement token in same family, issue new access token. Reuse detection revokes family. |

### 2.4 `POST /api/v1/users/logout` — Revoke refresh token *(supporting auth API)*

| Property | Value |
|---|---|
| Auth | Bearer access token |
| Request DTO `LogoutRequest` | `refreshToken` (string, required) |
| Response | 204 No Content (idempotent) |
| Errors | 401 `UNAUTHENTICATED`; 400 `VALIDATION_FAILED` |
| Behavior | Revoke the presented refresh token (and optionally the current token family); does not affect other devices. |

### 2.5 `GET /api/v1/users/me` — Current profile

| Property | Value |
|---|---|
| Auth | Bearer (CUSTOMER or ADMIN) |
| Headers | `Authorization` |
| Request DTO | None |
| Response 200 `UserResponse` | As in register, plus `roles[]`, `status`, `lastLoginAt?` |
| Errors | 401 `UNAUTHENTICATED`; 404 `RESOURCE_NOT_FOUND` if account deleted/disabled; 403 `ACCOUNT_DISABLED` |

### 2.6 `GET /.well-known/jwks.json` *(supporting, Gateway/internal)*

- Public key set for JWT validation; cached by Gateway/services. Not routed for business use. No auth. Response 200 `{ "keys": [ { "kty": "RSA", "kid": "...", "use": "sig", "alg": "RS256", "n": "...", "e": "..." } ] }`.

---

## 3. Movie Service

### 3.1 `GET /api/v1/movies` — List public movies

| Property | Value |
|---|---|
| Auth | Public (optional Bearer ADMIN to include non-ACTIVE via `status`) |
| Query | `q?` (title contains, 1–100), `genre?` (genre slug), `language?` (language code), `status?` (ADMIN only; one of `DRAFT,ACTIVE,ARCHIVED`; non-admin asking for non-ACTIVE → 403), `page`, `size`, `sort` (`title,asc|desc`, `releaseDate,asc|desc`; default `releaseDate,desc`) |
| Response 200 | `Page<MovieSummaryResponse>`: `id`, `title`, `slug`, `durationMinutes`, `releaseDate?`, `certificate?`, `posterUrl?`, `genres[]` (names), `languages[]` (`{code,name}`), `status` (ACTIVE for public) |
| Errors | 400 validation / invalid sort; 403 `ACCESS_DENIED` (non-admin status filter); 503 `DEPENDENCY_UNAVAILABLE` |

### 3.2 `GET /api/v1/movies/{id}` — Movie details

| Property | Value |
|---|---|
| Auth | Public for ACTIVE movies; Bearer (any role) may include DRAFT/ARCHIVED if ADMIN, otherwise 404 |
| Path | `id` UUID |
| Response 200 `MovieResponse` | `id`, `title`, `slug`, `description?`, `durationMinutes`, `releaseDate?`, `certificate?`, `posterUrl?`, `trailerUrl?`, `status`, `genres[]` (names), `languages[]` (`{code,name}`), `version`, `createdAt`, `updatedAt`; `ETag: "v{version}"` |
| Errors | 400 `VALIDATION_FAILED` (malformed UUID); 404 `RESOURCE_NOT_FOUND`; 503 |

### 3.3 `POST /api/v1/movies` — Create movie (ADMIN)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Request DTO `UpsertMovieRequest` | `title` (required, 1–200); `description?` (≤2000); `durationMinutes` (required, integer 1–600); `releaseDate?` (ISO date, not before 1900-01-01); `certificate?` (≤10, e.g. `U`, `UA`, `A`); `posterUrl?` (valid http/https URL ≤500); `trailerUrl?` (valid http/https URL ≤500); `status?` (`DRAFT|ACTIVE`, default `DRAFT`); `genres` (required, 1–10 items, each 1–50 chars; canonicalized, unknown genres are created in `genres`); `languages` (required, 1–5 items of `{code: BCP-47-like uppercase 2–10, name: 1–50}`) |
| Response 201 `MovieResponse` | Same shape as detail + `Location: /api/v1/movies/{id}` + `ETag` |
| Errors | 400 `VALIDATION_FAILED`; 401; 403 `ACCESS_DENIED`; 409 `MOVIE_ALREADY_EXISTS` (duplicate generated slug, e.g. same title+release year collision resolved by suffix; if still conflict); 503 |
| Side effect | In one tx: insert movie + genres links + languages + outbox `movie.changed(CREATED)`. |

### 3.4 `PUT /api/v1/movies/{id}` — Replace movie metadata (ADMIN)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Headers | `If-Match: "v{currentVersion}"` required |
| Request DTO | `UpsertMovieRequest` (same validation as create; `status` may also be `ARCHIVED`) |
| Response 200 `MovieResponse` | Updated resource + new `ETag` |
| Errors | 400 `VALIDATION_FAILED`; 401/403; 404 `RESOURCE_NOT_FOUND`; 412 `VERSION_MISMATCH` (missing/stale `If-Match`); 409 `MOVIE_UPDATE_CONFLICT`; 503 |
| Side effect | Optimistic update (`version` compare-and-increment); genres/languages replaced; outbox `movie.changed(UPDATED)` uses full new snapshot. Archived movies remain readable by show references but cannot be used for new shows. |

---

## 4. Theatre Service

### 4.1 `GET /api/v1/theatres` — List theatres

| Property | Value |
|---|---|
| Auth | Public |
| Query | `cityId?` UUID, `city?` (name/slug, 1–100), `q?` (name/locality contains, 1–100), `page`, `size`, `sort` (`name,asc|desc` default `name,asc`) |
| Response 200 | `Page<TheatreSummaryResponse>`: `id`, `name`, `city` (`{id,name,state}`), `locality?`, `addressLine1`, `pincode?`, `latitude?`, `longitude?`, `status` |
| Errors | 400 validation, including invalid UUID/`cityId` conflict with `city`; 503 |

### 4.2 `GET /api/v1/theatres/{id}` — Theatre details with screens

| Property | Value |
|---|---|
| Auth | Public |
| Response 200 `TheatreDetailResponse` | Summary fields + `addressLine2?`, `screens[]` (`{id,name,layoutVersion,seatCount,status}`), `version`, timestamps, `ETag` |
| Errors | 400; 404 `RESOURCE_NOT_FOUND`; 503 |

### 4.3 `POST /api/v1/theatres` — Create theatre (ADMIN)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Request DTO `CreateTheatreRequest` | `name` (1–150, required); `addressLine1` (1–200, required); `addressLine2?` (≤200); `locality?` (≤120); `pincode?` (`^[1-9][0-9]{5}$` for India, optional); `latitude?` (-90..90); `longitude?` (-180..180); `city` (required object `{name: 1–100, state: 1–100, countryCode: default "IN", 2 uppercase letters}`) |
| Response 201 `TheatreDetailResponse` | New theatre (screens empty) + `Location` |
| Errors | 400 `VALIDATION_FAILED`; 401/403; 409 `THEATRE_ALREADY_EXISTS` (same city + normalized name + addressLine1); 503 |
| Behavior | Upsert/find `cities` by `(slug(name), slug(state), countryCode)` in the same tx; insert theatre with status `ACTIVE`; outbox `theatre.changed` full snapshot. |

### 4.4 `POST /api/v1/theatres/{theatreId}/screens` — Create screen with initial seat layout (ADMIN, supporting)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Request DTO `CreateScreenRequest` | `name` (1–60, required, unique within theatre); `seats` (required, 1–500 items; each `{rowLabel: 1–5 alphanumeric, seatNumber: integer 1–999, seatLabel: 1–10 uppercase, category: REGULAR|PREMIUM|RECLINER}`; unique `(rowLabel, seatNumber)` and unique `seatLabel` within layout) |
| Response 201 `ScreenResponse` | `id`, `theatreId`, `name`, `layoutVersion` (1), `seatCount`, `status`, `seats[]`, `createdAt`, `ETag` |
| Errors | 400 validation (duplicate seat labels/numbers, layout limits); 401/403; 404 `RESOURCE_NOT_FOUND` (theatre); 409 `SCREEN_ALREADY_EXISTS`; 503 |
| Side effect | Insert screen + seats(layout_version=1); outbox `theatre.changed` with updated screens summary. |

### 4.5 `PUT /api/v1/screens/{screenId}/layout` — Publish new seat layout version (ADMIN, supporting)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Headers | `If-Match: "v{screenVersion}"` |
| Request DTO `UpdateLayoutRequest` | `seats` (required, 1–500, same item rules as create; at most 500) |
| Response 200 `ScreenResponse` | `layoutVersion` incremented by 1; new seats inserted with the new version; old rows retained for existing shows |
| Errors | 400 validation; 401/403; 404; 412 `VERSION_MISMATCH`; 503. Layout updates are allowed even with future shows: existing shows keep their pinned layout snapshot |
| Side effect | New shows use the new layout version. Existing published shows and their inventory snapshots are untouched. Outbox `theatre.changed` (screens summary updated). |

---

## 5. Show Service

### 5.1 `GET /api/v1/shows` — List published shows

| Property | Value |
|---|---|
| Auth | Public |
| Query | `movieId?` UUID, `cityId?` UUID, `theatreId?` UUID, `screenId?` UUID, `date?` (`YYYY-MM-DD`, interpreted in theatre-local date service config, default IST; converted to UTC range), `language?` (2–10 code), `format?` (`2D|3D|IMAX|4DX|DOLBY`), `page`, `size`, `sort` (`startTime,asc` default, `startTime,desc`, `minPrice,asc` if denormalized; otherwise allow `startTime` only) |
| Response 200 | `Page<ShowSummaryResponse>`: `id`, `movieId`, `movieTitle`, `theatreId`, `theatreName`, `screenId`, `screenName`, `cityId`, `cityName`, `languageCode`, `format`, `startTime`, `endTime`, `minPrice` (string), `currency`, `status` (`PUBLISHED`) |
| Errors | 400 validation/invalid date or format; 503 |
| Behavior | Only `status=PUBLISHED` shows; excludes `CANCELLED`/`DRAFT`. Display summary fields are stored snapshots on the show (no cross-service joins). |

### 5.2 `GET /api/v1/shows/{id}` — Show details with pricing

| Property | Value |
|---|---|
| Auth | Public for PUBLISHED; ADMIN can view DRAFT/PUBLISHING/CANCELLED |
| Response 200 `ShowDetailResponse` | Summary fields + `screenLayoutVersion`, `pricing[]` (`{seatCategory, amount}`), `status`, `createdAt`, `updatedAt` |
| Errors | 400; 404 `RESOURCE_NOT_FOUND` (missing or not visible); 503 |

### 5.3 `POST /api/v1/shows` — Schedule show (ADMIN)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Request DTO `CreateShowRequest` | `movieId` (UUID, required); `screenId` (UUID, required); `languageCode` (required, must be one of the movie's languages); `format` (required, enum `2D,3D,IMAX,4DX,DOLBY`); `startTime` (required, ISO UTC, must be in the future); `currency` (required, `INR` for MVP); `pricing` (required, 1–5 items `{seatCategory: REGULAR|PREMIUM|RECLINER, amount: decimal string 0.00–99999.99}`; must cover **every** category present in the screen's current layout, with unique categories) |
| Response 201 `ShowDetailResponse` | When movie/screen validated, inventory initialized and show marked `PUBLISHED` + `Location: /api/v1/shows/{id}` |
| Response 202 `ShowDetailResponse` | Show persisted in `DRAFT`/`PUBLISHING` because inventory initialization could not complete yet; includes `Retry-After: 5` and `Location`; activation worker retries idempotent inventory init and publishes later |
| Errors | 400 validation (past start time, pricing mismatch, end time overflow); 401/403; 404 `MOVIE_NOT_FOUND` / `SCREEN_NOT_FOUND`; 409 `SHOW_TIME_CONFLICT` (overlaps an existing non-cancelled show on the same screen; also DB exclusion constraint backstop); 422 `MOVIE_NOT_ACTIVE` / `SCREEN_INACTIVE`; 503 `DEPENDENCY_UNAVAILABLE` (movie/theatre validation could not be performed; no show created). Inventory outage after show persistence results in 202 DRAFT, not 503 rollback. |
| Behavior | 1) validate movie via movie-service, 2) get screen/layout via theatre-service, 3) compute endTime from movie duration + cleaning buffer (e.g. 15 min) and verify no overlap, 4) persist show `PUBLISHING` + pricing + display snapshot + conflict-safe (`EXCLUDE` constraint) in local tx, 5) call inventory idempotent init with layout snapshot, 6) mark `PUBLISHED` + outbox `show.changed(PUBLISHED)`. Existing show overlap is also rejected by the PostgreSQL exclusion constraint. |

---

## 6. Inventory Service

### 6.1 `GET /api/v1/shows/{showId}/seats` — Authoritative seat map

| Property | Value |
|---|---|
| Auth | Public |
| Path/Query | `showId` UUID; `category?` (`REGULAR|PREMIUM|RECLINER`) |
| Response 200 `SeatMapResponse` | `showId`, `movieId`, `movieTitle`, `theatreId`, `theatreName`, `screenId`, `screenName`, `cityName`, `startTime`, `currency`, `seatCount`, `seats[]` (`{seatId, label, rowLabel, seatNumber, category, price, availability: AVAILABLE|LOCKED|BOOKED}`) |
| Errors | 400; 404 `SHOW_NOT_FOUND`; 503 |
| Notes | Internal `RELEASED` is exposed as `AVAILABLE` (available for purchase). No lock IDs, owner IDs, booking IDs or expiry details of other users are exposed. Not cached in Redis; served from `inventory_db` read. Could add `ETag`/short cache-control later; correctness first. |

### 6.2 `POST /api/v1/seat-locks` — Acquire temporary multi-seat lock

| Property | Value |
|---|---|
| Auth | Bearer CUSTOMER or ADMIN |
| Headers | `Idempotency-Key` required |
| Request DTO `CreateSeatLockRequest` | `showId` (UUID required); `seatIds` (array of UUID, required, 1–10 unique items; duplicates rejected) |
| Response 201 `SeatLockResponse` | `lockId`, `showId`, `status` (`ACTIVE`), `seats[]` (`{seatId, label, rowLabel, seatNumber, category, price}`), `seatCount`, `totalAmount` (decimal string), `currency`, `expiresAt`, `createdAt` |
| Replay | 200 same body + `Idempotency-Replayed: true` |
| Errors | 400 validation (empty/duplicate/too many seats, malformed UUID), 400 `IDEMPOTENCY_KEY_REQUIRED`; 401; 404 `SHOW_NOT_FOUND` / `SEAT_NOT_FOUND` (seat not part of show layout); 409 `SEAT_UNAVAILABLE` (`details.conflictingSeatIds`), 409 `SHOW_NOT_SELLABLE` (draft/cancelled/started), 409 `IDEMPOTENCY_REQUEST_IN_PROGRESS` / `IDEMPOTENCY_KEY_REUSED`; 429; 503 `DEPENDENCY_UNAVAILABLE` (Redis locks unavailable — fail closed; `Retry-After: 2`) |
| Behavior | Redis Lua fast filter then PostgreSQL authoritative multi-row transaction (`FOR UPDATE`, all-or-nothing, DB time expiry). Emits `seat.locked` via outbox. Lock TTL default 300 s. |

### 6.3 `DELETE /api/v1/seat-locks/{lockId}` — Release own active lock

| Property | Value |
|---|---|
| Auth | Bearer owner (CUSTOMER/ADMIN) |
| Path | `lockId` UUID |
| Response | 204 No Content (idempotent if already `RELEASED`/`EXPIRED` and owned by caller) |
| Errors | 400; 401; 404 `RESOURCE_NOT_FOUND` (unknown or not owned); 409 `LOCK_CLAIMED_BY_BOOKING` (lock already claimed by a booking; cancel the booking instead); 503 |
| Behavior | DB transaction conditional update (`state='LOCKED' AND lock_id=:lockId`), Redis compare-and-delete; emits `seat.released` via outbox. |

---

## 7. Booking Service

### 7.1 `POST /api/v1/bookings` — Create pending booking for a lock

| Property | Value |
|---|---|
| Auth | Bearer CUSTOMER or ADMIN |
| Headers | `Idempotency-Key` required |
| Request DTO `CreateBookingRequest` | `showId` (UUID required); `seatIds` (1–10 unique UUIDs, must match lock); `lockId` (UUID required) |
| Response 201 `BookingResponse` | `id`, `showId`, `movieTitle`, `theatreName`, `screenName`, `cityName`, `showStartAt`, `seats[]` (`{seatId, label, category, price}`), `totalAmount` (string), `currency`, `status` (`PENDING`), `lockId`, `expiresAt`, `paymentId` (null until initiated), `createdAt`, `updatedAt`, `version` |
| Replay | 200 with current booking representation + `Idempotency-Replayed: true` |
| Errors | 400 validation; 401; 404 `LOCK_NOT_FOUND`; 409 `LOCK_NOT_OWNED` / `SEAT_MISMATCH` / `SHOW_MISMATCH` / `LOCK_ALREADY_CLAIMED` / `SHOW_NOT_SELLABLE` / `IDEMPOTENCY_KEY_REUSED` / `IDEMPOTENCY_REQUEST_IN_PROGRESS`; 410 `LOCK_EXPIRED`; 429; 503 `INVENTORY_UNAVAILABLE` (no booking committed) |
| Behavior | Validates lock quote (amount comes from inventory, never client), persists `PENDING` booking + seats + history + Saga `AWAITING_LOCK_CLAIM` + outbox `booking.created`, then claims lock idempotently. If claim is definitively rejected, marks booking `FAILED` and returns 409/410; if claim outcome is unknown, returns 201 `PENDING` and the recovery worker resolves it. Response `expiresAt` equals lock expiry; payment must complete and seats must be confirmed before that time. |

### 7.2 `GET /api/v1/bookings/{id}` — Booking details

| Property | Value |
|---|---|
| Auth | Bearer owner or ADMIN |
| Response 200 `BookingDetailResponse` | `BookingResponse` fields + `paymentId?`, `refundableAmount?`, `cancellationAllowed` (boolean), `history[]` (`{fromStatus, toStatus, reason, occurredAt}`) |
| Errors | 400; 401; 404 `RESOURCE_NOT_FOUND` (unknown or not owner); 503 |

### 7.3 `GET /api/v1/bookings` — Booking history

| Property | Value |
|---|---|
| Auth | Bearer (returns only caller's bookings; ADMIN may pass `userId` filter) |
| Query | `status?` (enum), `from?` / `to?` (ISO dates/timestamps on `createdAt`, `from <= to`), `userId?` (ADMIN only; non-admin → 403), `page`, `size`, `sort` (`createdAt,desc` default, `createdAt,asc`) |
| Response 200 | `Page<BookingSummaryResponse>`: `id`, `showId`, `movieTitle`, `theatreName`, `showStartAt`, `seatCount`, `totalAmount`, `currency`, `status`, `createdAt` |
| Errors | 400; 401; 403 `ACCESS_DENIED` (non-admin `userId`); 503 |

### 7.4 `POST /api/v1/bookings/{id}/cancel` — Cancel booking

| Property | Value |
|---|---|
| Auth | Bearer owner or ADMIN |
| Headers | `Idempotency-Key` optional (state machine is idempotent; header accepted for audit/replay) |
| Request body | Optional `{ "reason": "string 1–240" }` |
| Response 200 `BookingResponse` | `PENDING → CANCELLED` (unpaid), or already `CANCELLED`/`REFUNDED` (idempotent success) |
| Response 202 `BookingResponse` | `CONFIRMED → REFUND_PENDING` (cancellation accepted, refund in progress; or already `REFUND_PENDING`) |
| Errors | 400; 401; 404 (unknown/not owner); 409 `INVALID_STATE` (FAILED/EXPIRED); 422 `CANCELLATION_WINDOW_CLOSED` (within 2 hours of show start or show already started); 503 |
| Behavior | Owner/ADMIN check; `PENDING` releases lock and emits `booking.cancelled`; `CONFIRMED` checks `now() < showStartAt - 2h`, transitions to `REFUND_PENDING` with CAS, emits `booking.cancelled`, triggers `CANCELLING` Saga (release seats + refund). Refund completion changes to `REFUNDED` asynchronously. |

---

## 8. Payment Service

### 8.1 `POST /api/v1/payments` — Initiate payment for a pending booking

| Property | Value |
|---|---|
| Auth | Bearer CUSTOMER or ADMIN (booking owner) |
| Headers | `Idempotency-Key` required |
| Request DTO `CreatePaymentRequest` | `bookingId` (UUID required); `paymentMethodToken` (string, 8–512, opaque sandbox/provider token; required; never raw card data); `provider` (optional, default `SANDBOX`, allowlist) |
| Response 202 `PaymentResponse` | `paymentId`, `bookingId`, `amount` (string, server-derived from booking), `currency`, `status` (`PENDING`, `UNKNOWN`, `SUCCEEDED` or `FAILED`), `nextAction` (`{type: SANDBOX_CONFIRM|REDIRECT, token?, url?, expiresAt}`; omitted when `SUCCEEDED`/`FAILED`), `failureCode?`, `refundedAmount` (`"0.00"`), `createdAt`, `updatedAt` |
| Replay | 200 same representation + `Idempotency-Replayed: true` |
| Errors | 400 validation; 401; 403 `ACCESS_DENIED` (not booking owner); 404 `BOOKING_NOT_FOUND`; 409 `BOOKING_NOT_PAYABLE` (not PENDING or past expiry), `PAYMENT_ALREADY_EXISTS` (another payment already active/succeeded for booking), `IDEMPOTENCY_KEY_REUSED`, `IDEMPOTENCY_REQUEST_IN_PROGRESS`; 429; 503 `BOOKING_SERVICE_UNAVAILABLE` / `PROVIDER_UNAVAILABLE` (no false success; if provider outcome is ambiguous after creation, return 202 with `UNKNOWN` and reconcile) |
| Behavior | **Amount/currency are never accepted from client.** Calls booking-service `payment-context`, verifies owner/status/payable/expiry, creates payment (`PENDING`) + attempt + outbox `payment.initiated`, calls sandbox provider with idempotency key and `expiresAt`. Provider timeout/5xx/ambiguous → payment `UNKNOWN`, never `FAILED`. Provider synchronous definitive capture → `SUCCEEDED` + outbox `payment.success` in the same flow (still 202). Provider synchronous definitive decline → `FAILED` + outbox `payment.failed` in the same flow (202 with `status=FAILED`, `failureCode`). Known-not-sent provider unavailability → 503 `PROVIDER_UNAVAILABLE`, payment left `PENDING` for retry. |

### 8.2 `GET /api/v1/payments/{id}` — Payment status

| Property | Value |
|---|---|
| Auth | Bearer owner or ADMIN |
| Response 200 `PaymentResponse` | `paymentId`, `bookingId`, `amount`, `currency`, `status` (`PENDING|SUCCEEDED|FAILED|UNKNOWN|REFUND_PENDING|PARTIALLY_REFUNDED|REFUNDED`), `provider`, `providerPaymentRef?` (masked/derived safe ID; no secrets), `failureCode?`, `failureMessage?` (safe), `refundedAmount`, `expiresAt?`, `capturedAt?`, `createdAt`, `updatedAt`; no `nextAction` token after completion |
| Errors | 400; 401; 404 (unknown/not owner); 503 |

### 8.3 `POST /api/v1/payments/webhooks` — Provider webhook *(public, signature-authenticated)*

| Property | Value |
|---|---|
| Auth | None (no JWT). `X-Provider-Signature` (hex HMAC-SHA256), `X-Provider-Timestamp` (epoch seconds or ISO-8601; tolerance ±300 s), `X-Provider-Event-Id` (provider event identifier) required |
| Request body | Provider event JSON (raw bytes used for signature): `{eventId, eventType: payment.captured|payment.failed|refund.succeeded|refund.failed, providerPaymentRef, providerRefundRef?, amount, currency, occurredAt, reasonCode?}`; validated against stored payment/refund references and amounts |
| Response 200 | `{"received": true}` — only after durable commit of webhook_events + state transition + outbox row (or for a verified duplicate/no-op) |
| Errors | 400 `VALIDATION_FAILED` (malformed body/unknown type); 401 `INVALID_SIGNATURE` / `STALE_SIGNATURE`; 429 rate limited; 503 transient processing failure (provider retries). Unknown payment/refund reference is never a 404; after signature verification it is durably recorded as `IGNORED` and acknowledged with 200 `{received:true, ignored:true}` (avoids leaking reference existence) |
| Behavior | Verify signature/timestamp → dedupe `(provider, provider_event_id)` → validate payment/refund reference, amount, currency → conditional payment/refund state transition (`PENDING/UNKNOWN → SUCCEEDED/FAILED`; verified late capture may correct `FAILED → SUCCEEDED`; refund success updates refund totals and payment `REFUND_PENDING → PARTIALLY_REFUNDED/REFUNDED`) → outbox `payment.success`/`payment.failed`/`payment.refunded` → commit → 200. Client-reported payment success is never accepted anywhere. |

### 8.4 `POST /api/v1/payments/{id}/refunds` — Refund payment (ADMIN, supporting)

| Property | Value |
|---|---|
| Auth | Bearer ADMIN |
| Headers | `Idempotency-Key` required |
| Request DTO `CreateRefundRequest` | `amount` (decimal string > 0, scale ≤2, ≤ refundable captured amount; required); `reason` (1–240, required); `reasonCode` (optional enum `CUSTOMER_SUPPORT, DUPLICATE, SHOW_CANCELLED, GOODWILL, OTHER`) |
| Response 202 `RefundResponse` | `refundId`, `paymentId`, `bookingId`, `amount`, `currency`, `status` (`REQUESTED|PROCESSING|SUCCEEDED|FAILED`), `reason?`, `failureCode?`, `createdAt`, `updatedAt` |
| Replay | 200 + `Idempotency-Replayed: true` |
| Errors | 400; 401; 403; 404 payment; 409 `REFUND_EXCEEDS_CAPTURED_AMOUNT` / `PAYMENT_NOT_REFUNDABLE`; 503 provider unavailable (refund row persisted as PROCESSING/retrying; retry/reconciliation handles) |
| Behavior | Row-lock payment; compute captured minus succeeded+pending refunds; persist refund (`REQUESTED`) and mark payment `REFUND_PENDING` before the provider call (no `payment.refunded` outbox yet); provider called with idempotent `refund:{refundId}`; on accepted/processing refund → `PROCESSING`; on provider success → refund `SUCCEEDED`, payment `PARTIALLY_REFUNDED`/`REFUNDED`, outbox `payment.refunded`; on definitive failure → refund `FAILED`, payment reverts to `SUCCEEDED`/`PARTIALLY_REFUNDED`, no `payment.refunded`. |

### 8.5 Internal payment endpoints (service auth only)

| Endpoint | Caller | Request | Response / Errors |
|---|---|---|---|
| `GET /internal/v1/payments/by-booking/{bookingId}/status` | booking-service | Path `bookingId` | 200 `{bookingId, paymentId?, status, amount, currency, refundedAmount, capturedAt?, refunds:[{refundId,status,amount,refundType,createdAt,completedAt?}]}`; 404 `PAYMENT_NOT_FOUND`; service auth 401/403 |
| `POST /internal/v1/payments/{paymentId}/refunds` | booking-service | Headers `Idempotency-Key` required (Saga uses `auto-refund:{bookingId}` or `cancel-refund:{bookingId}`); body `{bookingId, amount, currency, reasonCode, reason, requestedBy: SAGA}` | 202/200 `RefundResponse` on acceptance (status `REQUESTED`/`PROCESSING`/`SUCCEEDED`/`FAILED`); 409 `REFUND_AMOUNT_MISMATCH` / `REFUND_EXCEEDS_CAPTURED_AMOUNT` / `PAYMENT_NOT_REFUNDABLE` / `REFUND_IN_PROGRESS` / `REFUND_FAILED`; 404; 503 |

---

## 9. Search Service (supporting discovery APIs)

All are public, `GET`, return 200 with paginated results or 400 validation errors; on Elasticsearch unavailability they return 503 `SEARCH_UNAVAILABLE` (no fabricated results), with short-TTL Redis caching for hot queries.

| Endpoint | Query parameters | Response item |
|---|---|---|
| `GET /api/v1/search/movies` | `q?` (1–100), `genre?`, `language?`, `page`, `size` (max 50), `sort=relevance|releaseDate,desc|title,asc` | `id, title, genres[], languages[], durationMinutes, releaseDate?, certificate?, posterUrl?` |
| `GET /api/v1/search/theatres` | `cityId?` or `city?`, `q?`, `movieId?` (theatres with published shows of movie), `page`, `size` (max 50), `sort=name,asc|relevance` | `id, name, city{id,name}, locality?, screens[] names, showCount? (for movieId filter)` |
| `GET /api/v1/search/shows` | `movieId?`, `cityId?`, `theatreId?`, `date?` (YYYY-MM-DD), `language?`, `genre?`, `format?`, `page`, `size` (max 50), `sort=startTime,asc|price,asc|popularity,desc` | `showId, movieId, movieTitle, theatreId, theatreName, screenName, cityId, cityName, startTime, languageCode, format, minimumPrice, currency, availableSeats (indicative)` |

Errors: 400 `VALIDATION_FAILED` (invalid date/enum/sort, missing city for some sorts), 429, 503. The `availableSeats` field is explicitly documented as indicative; clients must call inventory seat map before locking.

---

## 10. Internal Inventory, Show and Booking APIs

Internal endpoints require a valid service token (audience = target service, scope per operation) and are blocked from public routing. Service tokens are obtained via the proposed internal OAuth2 client-credentials endpoint (`POST /oauth2/token` on user-service, never routed publicly; see LLD §12.1). The acting user for user-scoped commands is carried in `X-Acting-User-Id` set by the calling service from validated state, never from client input.

### 10.1 Show → Inventory initialization

`PUT /internal/v1/shows/{showId}/inventory` — caller show-service

Request `InventoryInitRequest`:

| Field | Type / Validation |
|---|---|
| `movieId`, `theatreId`, `screenId`, `cityId` | UUID, required |
| `movieTitle`, `theatreName`, `screenName`, `cityName` | string required (display snapshots for booking/notification) |
| `screenLayoutVersion` | integer ≥1 required |
| `startTime`, `endTime` | ISO UTC, required, `endTime > startTime`, start in future |
| `currency` | `INR` required |
| `pricing[]` | 1–5 items `{seatCategory, amount}` unique categories |
| `seats[]` | 1–500 items `{seatId, rowLabel, seatNumber, seatLabel, category}` unique seatIds/labels; each seat's category must exist in `pricing` |

Responses: 201 `{showId, seatCount, currency, initializedAt, alreadyInitialized:false}`; 200 with `alreadyInitialized:true` when the same payload is replayed (canonical request hash matches); 409 `INVENTORY_INIT_CONFLICT` for a different payload on an already initialized show; 400 validation. In one tx inserts `inventory_shows` + `show_seats(AVAILABLE)` with price snapshot; no Kafka event required (sync contract).

### 10.2 Booking → Inventory lock commands

| Endpoint | Caller | Request | Response / Errors |
|---|---|---|---|
| `GET /internal/v1/seat-locks/{lockId}/quote` | booking-service | Query `showId`, `seatIds` (comma-separated UUIDs); header `X-Acting-User-Id` | 200 `LockQuoteResponse`: `lockId, userId, showId, status (ACTIVE), seats[{seatId,label,rowLabel,seatNumber,category,price}], totalAmount, currency, expiresAt, showStartAt, display{movieTitle,theatreName,screenName,cityName}`. 404 `LOCK_NOT_FOUND`; 409 `LOCK_NOT_OWNED` / `LOCK_STATE_INVALID` / `SHOW_MISMATCH` / `SEAT_MISMATCH`; 410 `LOCK_EXPIRED` |
| `POST /internal/v1/seat-locks/{lockId}/claim` | booking-service | Body `{bookingId, userId, showId, seatIds[]}`; header `Idempotency-Key: claim:{bookingId}` | 200 `{lockId, bookingId, status:"CLAIMED", expiresAt}`; idempotent same booking; 404; 409 `LOCK_ALREADY_CLAIMED` (other booking) / `LOCK_STATE_INVALID` / `LOCK_NOT_OWNED` / `SEAT_MISMATCH`; 410 `LOCK_EXPIRED` |
| `POST /internal/v1/seat-locks/{lockId}/confirm` | booking-service | Body `{bookingId, userId, showId, seatIds[]}`; header `Idempotency-Key: confirm:{bookingId}` | 200 `ConfirmResult {lockId, bookingId, status:"CONFIRMED", seats[], confirmedAt, alreadyConfirmed}`; 404; 409 `LOCK_NOT_CLAIMED` / `LOCK_ALREADY_CONFIRMED` / `SEAT_NOT_HELD` / `LOCK_NOT_OWNED`; 410 `LOCK_EXPIRED` (strict DB-time check; no grace) |
| `POST /internal/v1/seat-locks/{lockId}/release` | booking-service | Body `{userId, bookingId?, reasonCode: BOOKING_FAILED|BOOKING_EXPIRED|CANCELLATION|CONFIRMATION_REJECTED}` | 200 `{lockId, status:"RELEASED"|"EXPIRED", alreadyReleased, releasedSeatCount?}`; idempotent no-op success if already released/expired; 404; 409 `LOCK_CLAIMED_BY_OTHER` / `LOCK_NOT_OWNED` |
| `POST /internal/v1/bookings/{bookingId}/release-seats` | booking-service | Body `{reasonCode: CANCELLATION|ADMIN_RELEASE|BOOKING_FAILED, showId?}` | 200 `{bookingId, releasedSeatCount, alreadyReleased, releasedAt?}` (idempotent); 404 `ALLOCATION_NOT_FOUND`; 409 `SHOW_ALREADY_STARTED` (cancellation not allowed); no cross-service auth from end users |

### 10.3 Booking internal APIs

| Endpoint | Caller | Request | Response / Errors |
|---|---|---|---|
| `GET /internal/v1/bookings/{id}/payment-context` | payment-service | Path booking `id` | 200 `PaymentContextResponse`: `{bookingId, userId, showId, status, totalAmount, currency, expiresAt, showStartAt, payable, notPayableReason?}` where `payable = status==PENDING && now() < expiresAt`; 404 `BOOKING_NOT_FOUND` |
| `GET /internal/v1/bookings/{bookingId}/ticket-summary`? | not required in baseline | Notification uses payload snapshot from `booking.confirmed`; contact comes from user-service | — |

### 10.4 User internal API (service auth only)

| Endpoint | Caller | Response |
|---|---|---|
| `GET /internal/v1/users/{userId}/contact` | notification-service | 200 `{userId, email, phone?, fullName}` — returns contact only to authenticated internal service; never logged; 404 if user missing. Optional `GET /internal/v1/users/{id}/summary` for display. |

---

## 11. Cross-Cutting Error Handling

- Controllers are thin; services throw typed domain exceptions (`SeatUnavailableException`, `LockExpiredException`, `InvalidStateTransitionException`, `IdempotencyConflictException`, `DependencyUnavailableException`, etc.) mapped by a per-service `@RestControllerAdvice` to the standard envelope and status codes.
- Validation errors from `MethodArgumentNotValidException`, `ConstraintViolationException`, malformed JSON (`HttpMessageNotReadableException`) → 400. Type mismatch/path UUID parse → 400. Missing auth/invalid JWT → 401. Role/ownership failures → 403 or 404 as specified. Method not allowed → 405. Unsupported media type → 415.
- Unknown exceptions → 500 `INTERNAL_ERROR` with correlation ID only; full stack logged server-side with secrets scrubbed.
- Rate limiting (Gateway): 429 with `Retry-After` and `X-RateLimit-*` headers where available.
- Gateway timeouts/circuit open → 503 `DEPENDENCY_UNAVAILABLE` or 504 `GATEWAY_TIMEOUT` with `Retry-After`; never a fake success.
- All endpoints return `X-Correlation-Id`; clients may supply one UUID and should log/quote it for support.

---

## 12. Open API Questions

1. Confirm whether `POST /shows` should respond 202 + DRAFT on inventory unavailability (proposed) or fail 503 without creating a show.
2. Confirm cancellation body/reason optional and 2-hour cutoff.
3. Confirm whether screen/layout admin endpoints (supporting) are in MVP scope; they are required to configure data for `POST /shows` and are included here.
4. Confirm whether admin partial refunds (`POST /payments/{id}/refunds`) are required in MVP; full refunds for cancellations are automatic.
