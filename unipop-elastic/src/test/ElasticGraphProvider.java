package test;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.LoadGraphWith;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.unipop.test.UnipopGraphProvider;

import java.io.IOException;
import java.net.URL;
import java.util.Map;

public class ElasticGraphProvider extends UnipopGraphProvider {

    private static final Class<?> SERVER;

    // Resolve the test-jar's server class only; do NOT start the container here. Under the JUnit
    // Platform, surefire discovers tests inside the Maven JVM, and the vintage engine builds the
    // TinkerPop structure-suite runner (which instantiates this provider) during discovery. An eager
    // start in <clinit> therefore launched an ES container in the Maven JVM that held host port 9200
    // for the whole build, so every test fork failed with "port is already allocated". The server's
    // accessors (getHttpAddress/getClient/deleteAllIndices) start it lazily on first real use.
    static {
        try {
            SERVER = Class.forName("org.unipop.elastic.suite.EmbeddedElasticsearchServer");
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException("Elasticsearch test server class not on the classpath", e);
        }
    }

    public ElasticGraphProvider() throws Exception {
        //patch for failing IO tests that write to disk
        System.setProperty("build.dir", System.getProperty("user.dir") + "/build");
    }

    @Override
    public Map<String, Object> getBaseConfiguration(String graphName, Class<?> test, String testMethodName, LoadGraphWith.GraphData loadGraphWith) {
        Map<String, Object> baseConfiguration = super.getBaseConfiguration(graphName, test, testMethodName, loadGraphWith);
        String configurationFile = getSchemaConfiguration(loadGraphWith);
        URL url = this.getClass().getResource(configurationFile);
        String file = url.getFile();
        if (System.getProperty("os.name").toLowerCase().contains("windows"))
            file = file.substring(1);
        baseConfiguration.put("providers", new String[]{file});
        baseConfiguration.put("bulk.max", 1000);
        baseConfiguration.put("bulk.graph", 10);
        baseConfiguration.put("bulk.multiplier", 10);
        baseConfiguration.put("addresses", getHttpAddress());

        return baseConfiguration;
    }

    private static String getHttpAddress() {
        try {
            return (String) SERVER.getMethod("getHttpAddress").invoke(null);
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException("Could not get Elasticsearch HTTP address", e);
        }
    }

    @Override
    public void loadGraphData(Graph graph, LoadGraphWith loadGraphWith, Class testClass, String testName) {
        super.loadGraphData(graph, loadGraphWith, testClass, testName);
        try {
            Object clientObj = SERVER.getMethod("getClient").invoke(null);
            ElasticsearchClient client = (ElasticsearchClient) clientObj;
            client.indices().refresh();
        } catch (final ReflectiveOperationException | IOException e) {
            throw new IllegalStateException("Failed to refresh Elasticsearch indices", e);
        }
    }

    public String getSchemaConfiguration(LoadGraphWith.GraphData loadGraphWith) {
        String confDirectory = "/configuration/" + System.getenv("conf") + "/";
        if (loadGraphWith != null)
            switch (loadGraphWith) {
                case MODERN:
                    return confDirectory + "modern";
                case GRATEFUL:
                    return confDirectory + "grateful";
                default:
                    return "/configuration/basic/default";
            }
        return "/configuration/basic/default/";
    }

    @Override
    public void clear(Graph g, Configuration configuration) throws Exception {
        super.clear(g, configuration);
        try {
            SERVER.getMethod("deleteAllIndices").invoke(null);
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to delete Elasticsearch indices", e);
        }
    }

    @Override
    public Object convertId(Object id, Class<? extends Element> c) {
        return id.toString();
    }
}
