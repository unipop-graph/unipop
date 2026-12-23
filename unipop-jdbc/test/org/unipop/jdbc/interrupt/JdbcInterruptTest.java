package org.unipop.jdbc.interrupt;

import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalInterruptedException;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.jooq.impl.DSL;
import org.json.JSONObject;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.unipop.jdbc.suite.EmbeddedPostgresServer;
import org.unipop.jdbc.utils.ContextManager;
import org.unipop.structure.UniGraph;

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Gremlin Server enforces evaluationTimeout by interrupting the evaluating thread. That has to stop the SQL
 * statement the thread is blocked on, and surface as the exception Gremlin Server reports as a timeout.
 */
public class JdbcInterruptTest {

    /** Far longer than any test waits, so a statement that is not cancelled fails the test. */
    private static final String SLEEP = "pg_sleep(60)";

    private static Connection monitor;
    private static ContextManager contextManager;
    private static GraphTraversalSource g;

    @BeforeClass
    public static void setUp() throws Exception {
        EmbeddedPostgresServer.ensureStarted();
        monitor = DriverManager.getConnection(EmbeddedPostgresServer.URL, EmbeddedPostgresServer.USER, "");
        try (Statement s = monitor.createStatement()) {
            s.execute("CREATE OR REPLACE VIEW slow_item AS SELECT 'a'::text AS id, 'n'::text AS name FROM " + SLEEP);
        }
        File file = new File(JdbcInterruptTest.class.getResource("/configuration/interrupt/graph.json").toURI());
        contextManager = new ContextManager(new JSONObject(new String(Files.readAllBytes(file.toPath()))));
        Configuration conf = new BaseConfiguration();
        conf.setProperty(Graph.GRAPH, UniGraph.class.getName());
        conf.setProperty("graphName", "interrupt");
        conf.setProperty("providers", file.getParent());
        g = UniGraph.open(conf).traversal();
    }

    @AfterClass
    public static void tearDown() throws Exception {
        if (g != null) g.close();
        if (contextManager != null) contextManager.close();
        if (monitor != null) monitor.close();
    }

    @Test
    public void interruptStopsATraversal() throws Exception {
        assertInterruptStops(() -> g.V().hasLabel("slow").toList());
    }

    @Test
    public void interruptStopsAStatement() throws Exception {
        assertInterruptStops(() -> contextManager.execute("select " + SLEEP));
    }

    @Test
    public void interruptStopsABatch() throws Exception {
        assertInterruptStops(() -> contextManager.batch(Arrays.asList(
                DSL.query("set application_name = 'batch'"),
                DSL.query("do $$ begin perform " + SLEEP + "; end $$"))));
    }

    @Test
    public void interruptInsideATransactionLeavesItAbleToRollBack() throws Exception {
        assertInterruptStops(() -> {
            contextManager.beginTransaction();
            try {
                contextManager.execute("select " + SLEEP);
            } finally {
                contextManager.rollbackTransaction();
            }
        });
        assertEquals(1, contextManager.fetch(DSL.select(DSL.one())).size());
    }

    private static void assertInterruptStops(Runnable work) throws Exception {
        FutureTask<Void> task = new FutureTask<>(work, null);
        Thread thread = new Thread(task);
        thread.start();
        awaitSleeping();
        thread.interrupt();
        try {
            task.get(10, TimeUnit.SECONDS);
            fail("the interrupted statement completed");
        } catch (ExecutionException e) {
            // Gremlin Server looks at the root cause to tell a timeout (598) from a failure (500)
            Throwable root = ExceptionUtils.getRootCause(e);
            assertTrue("root cause was " + root, root instanceof TraversalInterruptedException);
        }
        assertEquals("statements still running", 0, sleeping());
    }

    private static void awaitSleeping() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (sleeping() == 0) {
            assertTrue("the statement never started", System.nanoTime() < deadline);
            Thread.onSpinWait();
        }
    }

    private static int sleeping() throws Exception {
        try (Statement s = monitor.createStatement();
             ResultSet rs = s.executeQuery("select count(*) from pg_stat_activity where wait_event = 'PgSleep'")) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
