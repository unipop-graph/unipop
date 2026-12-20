package test;

import org.apache.commons.configuration2.Configuration;
import org.apache.tinkerpop.gremlin.LoadGraphWith;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.unipop.elastic.common.ElasticClient;

import java.util.Collections;

/**
 * Created by sbarzilay on 4/12/16.
 */
public class RestGraphProvider extends ElasticGraphProvider {
    public RestGraphProvider() throws Exception {
    }

    @Override
    public void loadGraphData(Graph graph, LoadGraphWith loadGraphWith, Class testClass, String testName) {
        // One short-lived client per load: close it, or every scenario leaks the low-level REST
        // client's I/O reactor threads (~1 per core + 1) until the JVM hits its thread limit.
        ElasticClient client = new ElasticClient(Collections.singletonList("http://localhost:9200"));
        try {
            client.validateIndex("edge");
            client.validateIndex("vertex");
        } finally {
            client.close();
        }
        super.loadGraphData(graph, loadGraphWith, testClass, testName);
    }

    @Override
    public void clear(Graph g, Configuration configuration) throws Exception {
        super.clear(g, configuration);
    }
}
