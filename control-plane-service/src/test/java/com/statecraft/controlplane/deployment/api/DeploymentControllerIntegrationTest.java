package com.statecraft.controlplane.deployment.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.statecraft.controlplane.deployment.domain.DeploymentState;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** End-to-end over the real REST surface, against real Postgres and Redis. */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DeploymentControllerIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void startedDeploymentAdvancesToExpandingWithHistory() {
        String serviceId = "checkout-service-" + UUID.randomUUID();

        ResponseEntity<DeploymentController.DeploymentResponse> created = start(serviceId);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        DeploymentController.DeploymentResponse body = created.getBody();
        assertThat(body).isNotNull();
        assertThat(body.state()).isEqualTo(DeploymentState.EXPANDING);
        assertThat(body.history()).extracting(DeploymentController.TransitionResponse::toState)
                .containsExactly(DeploymentState.INIT, DeploymentState.EXPANDING);

        ResponseEntity<DeploymentController.DeploymentResponse> fetched =
                restTemplate.getForEntity(url("/deployments/" + body.id()), DeploymentController.DeploymentResponse.class);
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody().state()).isEqualTo(DeploymentState.EXPANDING);
    }

    @Test
    void abortMovesToRollingBackAndCannotBeAbortedAgain() {
        String serviceId = "billing-service-" + UUID.randomUUID();
        UUID id = start(serviceId).getBody().id();

        ResponseEntity<DeploymentController.DeploymentResponse> aborted =
                restTemplate.postForEntity(url("/deployments/" + id + "/abort"), null, DeploymentController.DeploymentResponse.class);
        assertThat(aborted.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(aborted.getBody().state()).isEqualTo(DeploymentState.ROLLING_BACK);

        ResponseEntity<DeploymentApiExceptionHandler.ErrorResponse> secondAbort = restTemplate.postForEntity(
                url("/deployments/" + id + "/abort"), null, DeploymentApiExceptionHandler.ErrorResponse.class);
        assertThat(secondAbort.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void secondActiveDeploymentForSameServiceIsRejected() {
        String serviceId = "payments-service-" + UUID.randomUUID();
        start(serviceId);

        ResponseEntity<DeploymentApiExceptionHandler.ErrorResponse> second = restTemplate.postForEntity(
                url("/deployments"),
                new DeploymentController.StartDeploymentRequest(serviceId, null, null),
                DeploymentApiExceptionHandler.ErrorResponse.class);

        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void statusForUnknownDeploymentIs404() {
        ResponseEntity<DeploymentApiExceptionHandler.ErrorResponse> response = restTemplate.getForEntity(
                url("/deployments/" + UUID.randomUUID()), DeploymentApiExceptionHandler.ErrorResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void omittedThresholdsDefaultToTheConfiguredGlobalValues() {
        String serviceId = "search-service-" + UUID.randomUUID();

        DeploymentController.DeploymentResponse body = start(serviceId).getBody();

        assertThat(body.p99ThresholdMs()).isEqualTo(500);
        assertThat(body.errorRateThreshold()).isEqualTo(0.05);
    }

    @Test
    void customThresholdsAreStoredAndReturned() {
        String serviceId = "inventory-service-" + UUID.randomUUID();

        ResponseEntity<DeploymentController.DeploymentResponse> created = restTemplate.postForEntity(
                url("/deployments"),
                new DeploymentController.StartDeploymentRequest(serviceId, 250.0, 0.01),
                DeploymentController.DeploymentResponse.class);

        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        DeploymentController.DeploymentResponse body = created.getBody();
        assertThat(body.p99ThresholdMs()).isEqualTo(250.0);
        assertThat(body.errorRateThreshold()).isEqualTo(0.01);

        ResponseEntity<DeploymentController.DeploymentResponse> fetched =
                restTemplate.getForEntity(url("/deployments/" + body.id()), DeploymentController.DeploymentResponse.class);
        assertThat(fetched.getBody().p99ThresholdMs()).isEqualTo(250.0);
        assertThat(fetched.getBody().errorRateThreshold()).isEqualTo(0.01);
    }

    private ResponseEntity<DeploymentController.DeploymentResponse> start(String serviceId) {
        return restTemplate.postForEntity(
                url("/deployments"),
                new DeploymentController.StartDeploymentRequest(serviceId, null, null),
                DeploymentController.DeploymentResponse.class);
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
