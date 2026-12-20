package org.unipop.jdbc.suite;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Stage;
import io.cucumber.guice.CucumberModules;
import org.apache.tinkerpop.gremlin.features.AbstractGuiceFactory;
import org.apache.tinkerpop.gremlin.features.World;
import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.OBJECT_FACTORY_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Cucumber runner for the TinkerPop 3.8 process-compliance feature suite, executed against the
 * JDBC (PostgreSQL) Unipop provider. Replaces the removed {@code ProcessStandardSuite} JUnit process tests.
 *
 * <p>Tags are excluded for capabilities Unipop's JDBC federation provider does not support:
 * graph computer, null/list/set/map/uuid/date-time property values, meta/multi-properties,
 * and user-supplied element ids.</p>
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("org/apache/tinkerpop/gremlin/test/features")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "org.apache.tinkerpop.gremlin.features")
@ConfigurationParameter(key = OBJECT_FACTORY_PROPERTY_NAME, value = "org.unipop.jdbc.suite.JdbcFeatureTest$JdbcGuiceFactory")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "progress, junit:target/cucumber.xml")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value =
        "not @GraphComputerOnly " +
                "and not @AllowNullPropertyValues " +
                "and not @MultiProperties " +
                "and not @MetaProperties " +
                "and not @UserSuppliedVertexIds " +
                "and not @UserSuppliedEdgeIds " +
                "and not @UserSuppliedVertexPropertyIds " +
                "and not @AllowListPropertyValues " +
                "and not @AllowSetPropertyValues " +
                "and not @AllowMapPropertyValues " +
                "and not @AllowUUIDPropertyValues " +
                "and not @AllowDateTimePropertyValues " +
                // TinkerGraph-specific call() service registry (search / degree.centrality) that a
                // federation provider does not implement; and io().read() of on-disk graph files
                // (not provisioned to this harness and not a federation capability).
                "and not @TinkerServiceRegistry " +
                "and not @StepRead")
public class JdbcFeatureTest {

    public static final class JdbcGuiceFactory extends AbstractGuiceFactory {
        public JdbcGuiceFactory() {
            super(Guice.createInjector(Stage.PRODUCTION, CucumberModules.createScenarioModule(), new ServiceModule()));
        }
    }

    public static final class ServiceModule extends AbstractModule {
        @Override
        protected void configure() {
            bind(World.class).to(JdbcWorld.class);
        }
    }
}
