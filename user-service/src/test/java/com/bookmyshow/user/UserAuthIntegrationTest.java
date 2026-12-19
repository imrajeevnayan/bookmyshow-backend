package com.bookmyshow.user;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.bookmyshow.user.api.dto.LoginRequest;
import com.bookmyshow.user.api.dto.LogoutRequest;
import com.bookmyshow.user.api.dto.RefreshRequest;
import com.bookmyshow.user.api.dto.RegisterRequest;
import com.bookmyshow.user.config.JwtProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(properties = {
        "eureka.client.enabled=false",
        "spring.cloud.discovery.enabled=false",
        "management.tracing.enabled=false"
})
@AutoConfigureMockMvc
class UserAuthIntegrationTest {

    private static final String PASSWORD = "Password123";
    private static final String NOTIFICATION_CLIENT_ID = "notification-service";
    private static final String NOTIFICATION_CLIENT_SECRET = "local-notification-service-secret";

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine")
                    .withDatabaseName("user_db")
                    .withUsername("test")
                    .withPassword("test");

    @DynamicPropertySource
    static void datasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JwtDecoder jwtDecoder;

    @Autowired
    private JwtProperties jwtProperties;

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("TRUNCATE TABLE refresh_tokens, user_roles, users RESTART IDENTITY CASCADE");
    }

    @Test
    void registerCreatesCustomerWithNormalizedEmailAndNoPasswordFields() throws Exception {
        RegisterRequest request = new RegisterRequest(
                "Alice@Example.com", PASSWORD, "Alice Customer", "+14155550100");

        MvcResult result = mockMvc.perform(post("/api/v1/users/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.email").value("alice@example.com"))
                .andExpect(jsonPath("$.fullName").value("Alice Customer"))
                .andExpect(jsonPath("$.phone").value("+14155550100"))
                .andExpect(jsonPath("$.roles[0]").value("CUSTOMER"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.emailVerified").value(false))
                .andExpect(jsonPath("$.createdAt").isNotEmpty())
                .andExpect(jsonPath("$.password").doesNotExist())
                .andExpect(jsonPath("$.passwordHash").doesNotExist())
                .andReturn();

        String storedHash = jdbcTemplate.queryForObject(
                "SELECT password_hash FROM users WHERE email = ?", String.class, "alice@example.com");
        assertThat(storedHash).isNotNull().startsWith("$2");
        assertThat(storedHash).isNotEqualTo(PASSWORD);
        assertThat(storedHash.length()).isGreaterThan(50);
    }

    @Test
    void registerRejectsDuplicateEmailCaseInsensitivelyAndDuplicatePhone() throws Exception {
        mockMvc.perform(post("/api/v1/users/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest("bob@example.com", PASSWORD, "Bob One", "+14155550101"))))
                .andExpect(status().isCreated());

        mockMvc.perform(post("/api/v1/users/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest("BOB@example.com", PASSWORD, "Bob Two", null))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("EMAIL_ALREADY_REGISTERED"));

        mockMvc.perform(post("/api/v1/users/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest("carol@example.com", PASSWORD, "Carol", "+14155550101"))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("PHONE_ALREADY_REGISTERED"));
    }

    @Test
    void validationErrorsUseStandardEnvelopeWithFieldErrors() throws Exception {
        RegisterRequest request = new RegisterRequest("not-an-email", "short", "A", "123");
        String correlationId = UUID.randomUUID().toString();

        mockMvc.perform(post("/api/v1/users/register")
                        .header("X-Correlation-Id", correlationId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isBadRequest())
                .andExpect(header().string("X-Correlation-Id", correlationId))
                .andExpect(jsonPath("$.timestamp").isNotEmpty())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.message").isNotEmpty())
                .andExpect(jsonPath("$.correlationId").value(correlationId))
                .andExpect(jsonPath("$.path").value("/api/v1/users/register"))
                .andExpect(jsonPath("$.fieldErrors").isArray())
                .andExpect(jsonPath("$.fieldErrors[0].field").isNotEmpty())
                .andExpect(jsonPath("$.fieldErrors[0].message").isNotEmpty());
    }

    @Test
    void loginIssuesSignedAccessTokenAndMeReturnsProfile() throws Exception {
        JsonNode registered = register("alice@example.com", PASSWORD, "Alice Customer", null);
        String userId = registered.get("id").asText();

        JsonNode tokens = login("ALICE@example.com", PASSWORD);
        String accessToken = tokens.get("accessToken").asText();

        assertThat(tokens.get("tokenType").asText()).isEqualTo("Bearer");
        assertThat(tokens.get("expiresIn").asLong()).isEqualTo(900L);
        assertThat(tokens.get("refreshExpiresIn").asLong()).isEqualTo(604800L);
        assertThat(tokens.get("refreshToken").asText()).hasSize(43);
        assertThat(tokens.get("user").get("lastLoginAt").asText()).isNotBlank();

        Jwt jwt = jwtDecoder.decode(accessToken);
        assertThat(jwt.getSubject()).isEqualTo(userId);
        assertThat(jwt.getIssuer().toString()).isEqualTo(jwtProperties.issuer());
        assertThat(jwt.getAudience()).containsExactly(jwtProperties.audience());
        assertThat(jwt.getClaimAsStringList("roles")).containsExactly("CUSTOMER");
        assertThat(((Number) jwt.getClaim("token_version")).intValue()).isZero();
        assertThat(jwt.getId()).isNotBlank();
        assertThat(jwt.getExpiresAt()).isAfter(jwt.getIssuedAt());
        assertThat(jwt.getExpiresAt()).isBefore(jwt.getIssuedAt().plusSeconds(1000));

        mockMvc.perform(get("/api/v1/users/me").header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(userId))
                .andExpect(jsonPath("$.email").value("alice@example.com"))
                .andExpect(jsonPath("$.roles[0]").value("CUSTOMER"));

        mockMvc.perform(get("/api/v1/users/me"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"))
                .andExpect(jsonPath("$.code").value("UNAUTHENTICATED"))
                .andExpect(jsonPath("$.correlationId").isNotEmpty());

        mockMvc.perform(get("/api/v1/users/me").header(HttpHeaders.AUTHORIZATION, "Bearer not-a-token"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Bearer"))
                .andExpect(jsonPath("$.code").value("UNAUTHENTICATED"));
    }

    @Test
    void refreshRotatesTokenAndReuseRevokesWholeFamily() throws Exception {
        register("alice@example.com", PASSWORD, "Alice Customer", null);
        JsonNode loginTokens = login("alice@example.com", PASSWORD);
        String firstRefresh = loginTokens.get("refreshToken").asText();

        JsonNode rotated = refresh(firstRefresh);
        String secondRefresh = rotated.get("refreshToken").asText();
        assertThat(secondRefresh).isNotEqualTo(firstRefresh);
        assertThat(rotated.get("accessToken").asText()).isNotBlank();

        // Presenting an already-rotated token is treated as theft and revokes
        // every active token in the family, including the newest one.
        mockMvc.perform(post("/api/v1/users/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new RefreshRequest(firstRefresh))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_REFRESH_TOKEN"));

        mockMvc.perform(post("/api/v1/users/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new RefreshRequest(secondRefresh))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_REFRESH_TOKEN"));

        Integer activeTokens = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM refresh_tokens WHERE revoked_at IS NULL", Integer.class);
        assertThat(activeTokens).isZero();
    }

    @Test
    void logoutIsAuthenticatedIdempotentAndRevokesRefreshFamily() throws Exception {
        register("alice@example.com", PASSWORD, "Alice Customer", null);
        JsonNode tokens = login("alice@example.com", PASSWORD);
        String accessToken = tokens.get("accessToken").asText();
        String refreshToken = tokens.get("refreshToken").asText();

        mockMvc.perform(post("/api/v1/users/logout")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new LogoutRequest(refreshToken))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("UNAUTHENTICATED"));

        mockMvc.perform(post("/api/v1/users/logout")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new LogoutRequest(refreshToken))))
                .andExpect(status().isNoContent());

        mockMvc.perform(post("/api/v1/users/logout")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new LogoutRequest(refreshToken))))
                .andExpect(status().isNoContent());

        mockMvc.perform(post("/api/v1/users/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new RefreshRequest(refreshToken))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_REFRESH_TOKEN"));
    }

    @Test
    void fiveFailedLoginsLockAccountTemporarily() throws Exception {
        register("alice@example.com", PASSWORD, "Alice Customer", null);

        for (int attempt = 1; attempt <= 4; attempt++) {
            mockMvc.perform(post("/api/v1/users/login")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(
                                    new LoginRequest("alice@example.com", "WrongPassword1"))))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.code").value("INVALID_CREDENTIALS"));
        }

        mockMvc.perform(post("/api/v1/users/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new LoginRequest("alice@example.com", "WrongPassword1"))))
                .andExpect(status().isLocked())
                .andExpect(header().exists(HttpHeaders.RETRY_AFTER))
                .andExpect(jsonPath("$.code").value("ACCOUNT_LOCKED"));

        mockMvc.perform(post("/api/v1/users/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new LoginRequest("alice@example.com", PASSWORD))))
                .andExpect(status().isLocked())
                .andExpect(header().exists(HttpHeaders.RETRY_AFTER))
                .andExpect(jsonPath("$.code").value("ACCOUNT_LOCKED"));

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM users WHERE email = ?", String.class, "alice@example.com");
        assertThat(status).isEqualTo("LOCKED");
    }

    @Test
    void unknownEmailReturnsGenericInvalidCredentials() throws Exception {
        mockMvc.perform(post("/api/v1/users/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new LoginRequest("nobody@example.com", "WrongPassword1"))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_CREDENTIALS"));
    }

    @Test
    void disabledAccountCannotLoginOrLoadProfile() throws Exception {
        JsonNode registered = register("alice@example.com", PASSWORD, "Alice Customer", null);
        String userId = registered.get("id").asText();
        String accessToken = login("alice@example.com", PASSWORD).get("accessToken").asText();

        jdbcTemplate.update("UPDATE users SET status = 'DISABLED' WHERE id = ?::uuid", userId);

        mockMvc.perform(post("/api/v1/users/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new LoginRequest("alice@example.com", PASSWORD))))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("ACCOUNT_DISABLED"));

        mockMvc.perform(get("/api/v1/users/me").header(HttpHeaders.AUTHORIZATION, "Bearer " + accessToken))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("ACCOUNT_DISABLED"));
    }

    @Test
    void jwksExposesPublicSigningKeyWithoutPrivateMaterial() throws Exception {
        mockMvc.perform(get("/.well-known/jwks.json"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.keys[0].kty").value("RSA"))
                .andExpect(jsonPath("$.keys[0].kid").value(jwtProperties.keyId()))
                .andExpect(jsonPath("$.keys[0].use").value("sig"))
                .andExpect(jsonPath("$.keys[0].alg").value("RS256"))
                .andExpect(jsonPath("$.keys[0].n").isNotEmpty())
                .andExpect(jsonPath("$.keys[0].e").isNotEmpty())
                .andExpect(jsonPath("$.keys[0].d").doesNotExist())
                .andExpect(jsonPath("$.keys[0].p").doesNotExist())
                .andExpect(jsonPath("$.keys[0].q").doesNotExist());
    }

    @Test
    void serviceTokenCanReadInternalContactAndUserTokenCannot() throws Exception {
        JsonNode registered = register("alice@example.com", PASSWORD, "Alice Customer", "+14155550100");
        String userId = registered.get("id").asText();
        String userAccessToken = login("alice@example.com", PASSWORD).get("accessToken").asText();

        MvcResult tokenResult = mockMvc.perform(post("/oauth2/token")
                        .with(httpBasic(NOTIFICATION_CLIENT_ID, NOTIFICATION_CLIENT_SECRET))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("grant_type", "client_credentials")
                        .param("scope", "user:contact:read")
                        .param("audience", "user-service"))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-store"))
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.expiresIn").value(300))
                .andExpect(jsonPath("$.scope").value("user:contact:read"))
                .andReturn();
        String serviceToken = read(tokenResult).get("accessToken").asText();

        Jwt serviceJwt = jwtDecoder.decode(serviceToken);
        assertThat(serviceJwt.getSubject()).isEqualTo(NOTIFICATION_CLIENT_ID);
        assertThat(serviceJwt.getClaimAsString("client_id")).isEqualTo(NOTIFICATION_CLIENT_ID);
        assertThat(serviceJwt.getClaimAsString("scope")).isEqualTo("user:contact:read");
        assertThat(serviceJwt.getAudience()).containsExactly("user-service");

        mockMvc.perform(get("/internal/v1/users/{id}/contact", userId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceToken))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-store"))
                .andExpect(jsonPath("$.userId").value(userId))
                .andExpect(jsonPath("$.email").value("alice@example.com"))
                .andExpect(jsonPath("$.phone").value("+14155550100"))
                .andExpect(jsonPath("$.fullName").value("Alice Customer"));

        mockMvc.perform(get("/internal/v1/users/{id}/contact", userId))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("UNAUTHENTICATED"));

        mockMvc.perform(get("/internal/v1/users/{id}/contact", userId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccessToken))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("ACCESS_DENIED"));

        mockMvc.perform(get("/internal/v1/users/{id}/contact", UUID.randomUUID()))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void serviceTokenEndpointRejectsBadClientScopeAndGrant() throws Exception {
        mockMvc.perform(post("/oauth2/token")
                        .with(httpBasic(NOTIFICATION_CLIENT_ID, "wrong-secret"))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("grant_type", "client_credentials"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "Basic realm=\"user-service\""))
                .andExpect(jsonPath("$.error").value("invalid_client"));

        mockMvc.perform(post("/oauth2/token")
                        .with(httpBasic(NOTIFICATION_CLIENT_ID, NOTIFICATION_CLIENT_SECRET))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("grant_type", "client_credentials")
                        .param("scope", "user:contact:read inventory:internal:write"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("invalid_scope"));

        mockMvc.perform(post("/oauth2/token")
                        .with(httpBasic(NOTIFICATION_CLIENT_ID, NOTIFICATION_CLIENT_SECRET))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("grant_type", "password"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("unsupported_grant_type"));
    }

    @Test
    void correlationIdIsEchoedWhenValidAndGeneratedWhenInvalid() throws Exception {
        String supplied = UUID.randomUUID().toString();
        MvcResult valid = mockMvc.perform(post("/api/v1/users/register")
                        .header("X-Correlation-Id", supplied)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest("alice@example.com", PASSWORD, "Alice Customer", null))))
                .andExpect(status().isCreated())
                .andExpect(header().string("X-Correlation-Id", supplied))
                .andReturn();
        assertThat(read(valid).get("id").asText()).isNotBlank();

        MvcResult invalid = mockMvc.perform(post("/api/v1/users/register")
                        .header("X-Correlation-Id", "not-a-uuid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest("alice@example.com", PASSWORD, "Alice Customer", null))))
                .andExpect(status().isConflict())
                .andReturn();
        String generated = invalid.getResponse().getHeader("X-Correlation-Id");
        assertThat(generated).isNotEqualTo("not-a-uuid");
        assertThat(UUID.fromString(generated)).isNotNull();
        assertThat(read(invalid).get("correlationId").asText()).isEqualTo(generated);
    }

    private JsonNode register(String email, String password, String fullName, String phone) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/users/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new RegisterRequest(email, password, fullName, phone))))
                .andExpect(status().isCreated())
                .andReturn();
        return read(result);
    }

    private JsonNode login(String email, String password) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/users/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new LoginRequest(email, password))))
                .andExpect(status().isOk())
                .andReturn();
        return read(result);
    }

    private JsonNode refresh(String refreshToken) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/users/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new RefreshRequest(refreshToken))))
                .andExpect(status().isOk())
                .andReturn();
        return read(result);
    }

    private JsonNode read(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsString(StandardCharsets.UTF_8));
    }
}
