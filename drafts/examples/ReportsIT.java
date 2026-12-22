package example;

import io.github.itsakashp.clickhouse.testcluster.ClickHouseTestCluster;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

// region spring
@SpringBootTest
@Testcontainers
class ReportsIT {

    @Container
    static final ClickHouseTestCluster cluster =
            ClickHouseTestCluster.builder("clickhouse/clickhouse-server:26.8")
                    .shards(2)
                    .replicas(2)
                    .build();

    @DynamicPropertySource
    static void clickhouse(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", cluster::jdbcUrl);
        registry.add("spring.datasource.username", cluster::username);
        registry.add("spring.datasource.password", cluster::password);
    }
}
// endregion spring
