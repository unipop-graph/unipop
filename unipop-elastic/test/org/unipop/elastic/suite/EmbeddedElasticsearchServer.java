package org.unipop.elastic.suite;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ExpandWildcard;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.rest5_client.Rest5ClientTransport;
import co.elastic.clients.transport.rest5_client.low_level.Rest5Client;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.util.List;

/** One Testcontainers ES 8 node per JVM (mirrors jdbc's EmbeddedPostgresServer). */
public final class EmbeddedElasticsearchServer {

    /** ES server image; override with -Dunipop.es.image=... (e.g. to test another 9.x). */
    public static final String IMAGE = System.getProperty("unipop.es.image",
            "docker.elastic.co/elasticsearch/elasticsearch:9.6.0");

    /** Optional ES JVM heap, e.g. -Dunipop.es.heap=512m. Testcontainers otherwise pins a 2 GB
     *  heap, which overcommits small CI runners / dev VMs (ES_JAVA_OPTS takes precedence). */
    private static final String HEAP = System.getProperty("unipop.es.heap", "");

    /** Container startup timeout in seconds (-Dunipop.es.startup.timeout). ES 9 boots slower than
     *  ES 8 (entitlements agent, more modules); Testcontainers' 60s default is too tight on shared
     *  CI runners and small VMs. */
    private static final long STARTUP_TIMEOUT_SECONDS =
            Long.getLong("unipop.es.startup.timeout", 180L);

    /** Fixed host port. The provider config files (and production ElasticClient built from them)
     *  use a hardcoded http://localhost:9200 address. UniGraph's ConfigurationControllerManager
     *  reads addresses from each provider JSON file and ignores the base-config "addresses" the
     *  GraphProvider injects, so the container MUST bind to this fixed port for the production
     *  client to reach it (mirrors jdbc's fixed EmbeddedPostgresServer.PORT = 54329). */
    public static final int PORT = 9200;

    private static volatile ElasticsearchContainer container;
    private static volatile ElasticsearchClient client;
    private static volatile Rest5Client restClient;

    private EmbeddedElasticsearchServer() {}

    public static synchronized void ensureStarted() {
        if (container != null) return;
        ElasticsearchContainer c = new ElasticsearchContainer(DockerImageName.parse(IMAGE))
                .withEnv("xpack.security.enabled", "false")
                .withEnv("action.destructive_requires_name", "false")
                .withEnv("discovery.type", "single-node");
        c.withStartupTimeout(java.time.Duration.ofSeconds(STARTUP_TIMEOUT_SECONDS));
        if (!HEAP.isBlank()) {
            c.withEnv("ES_JAVA_OPTS", "-Xms" + HEAP + " -Xmx" + HEAP);
        }
        // Bind container 9200 -> fixed host 9200 so the hardcoded localhost:9200 in the
        // provider config files resolves (see PORT javadoc above).
        c.setPortBindings(List.of(PORT + ":9200"));
        c.start();
        String host = c.getHost();
        int port = c.getMappedPort(9200);
        Rest5Client rc = Rest5Client.builder(java.net.URI.create("http://" + host + ":" + port)).build();
        ElasticsearchClient ec = new ElasticsearchClient(new Rest5ClientTransport(rc, new JacksonJsonpMapper()));
        container = c;
        restClient = rc;
        client = ec;
        Runtime.getRuntime().addShutdownHook(new Thread(EmbeddedElasticsearchServer::stop));
    }

    public static String getHttpAddress() {
        ensureStarted();
        return "http://" + container.getHost() + ":" + container.getMappedPort(9200);
    }

    public static ElasticsearchClient getClient() {
        ensureStarted();
        return client;
    }

    /** Delete all non-system indices (per-scenario reset). Requires action.destructive_requires_name=false. */
    public static void deleteAllIndices() {
        ensureStarted();
        try {
            client.indices().delete(d -> d
                    .index("*")
                    .ignoreUnavailable(true)
                    .allowNoIndices(true)
                    .expandWildcards(ExpandWildcard.Open, ExpandWildcard.Closed));
        } catch (IOException e) {
            throw new IllegalStateException("failed to delete indices", e);
        }
    }

    private static void stop() {
        try { if (restClient != null) restClient.close(); } catch (IOException ignored) {}
        if (container != null) container.stop();
    }
}
