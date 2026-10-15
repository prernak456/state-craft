package com.statecraft.workload.item.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ItemControllerIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));

    @DynamicPropertySource
    static void datasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void createsAndReadsAnItem() {
        var request = new ItemController.CreateItemRequest("canary widget", 1_999);

        ResponseEntity<ItemController.ItemResponse> created =
                restTemplate.postForEntity(url("/items"), request, ItemController.ItemResponse.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getBody()).isNotNull();
        assertThat(created.getBody().displayName()).isEqualTo("canary widget");

        ResponseEntity<ItemController.ItemResponse> fetched = restTemplate.getForEntity(
                url("/items/" + created.getBody().id()), ItemController.ItemResponse.class);
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody().priceCents()).isEqualTo(1_999);
    }

    @Test
    void reportsItsConfiguredVersion() {
        ResponseEntity<ItemController.VersionResponse> response =
                restTemplate.getForEntity(url("/version"), ItemController.VersionResponse.class);
        assertThat(response.getBody().workloadVersion()).isEqualTo("stable");
    }

    @Test
    void exposesTheMetricsTheControlPlaneQueries() {
        restTemplate.getForEntity(url("/version"), String.class);

        String metrics = restTemplate.getForObject(url("/actuator/prometheus"), String.class);

        assertThat(metrics)
                .as("histogram buckets are what histogram_quantile (the P99 query) reads")
                .contains("http_server_requests_seconds_bucket{")
                .as("the label the canary PromQL filters on")
                .contains("workload_version=\"stable\"");
    }

    private String url(String path) {
        return "http://localhost:" + port + path;
    }
}
