package org.unipop.integration.suite;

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

@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("org/apache/tinkerpop/gremlin/test/features")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "org.apache.tinkerpop.gremlin.features")
@ConfigurationParameter(key = OBJECT_FACTORY_PROPERTY_NAME, value = "org.unipop.integration.suite.IntegFeatureTest$IntegGuiceFactory")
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
                "and not @AllowDateTimePropertyValues")
public class IntegFeatureTest {

    public static final class IntegGuiceFactory extends AbstractGuiceFactory {
        public IntegGuiceFactory() {
            super(Guice.createInjector(Stage.PRODUCTION, CucumberModules.createScenarioModule(), new ServiceModule()));
        }
    }

    public static final class ServiceModule extends AbstractModule {
        @Override protected void configure() { bind(World.class).to(IntegWorld.class); }
    }
}
