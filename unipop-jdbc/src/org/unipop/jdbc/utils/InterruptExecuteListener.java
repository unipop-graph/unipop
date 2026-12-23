package org.unipop.jdbc.utils;

import org.jooq.ExecuteContext;
import org.jooq.impl.DefaultExecuteListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Cancels a running statement when the thread executing it is interrupted, which is how Gremlin Server
 * enforces evaluationTimeout. A thread blocked in a JDBC call does not react to an interrupt itself, so
 * another thread has to look at its interrupt flag. The flag is only read here, never cleared.
 */
class InterruptExecuteListener extends DefaultExecuteListener {
    private static final Logger logger = LoggerFactory.getLogger(InterruptExecuteListener.class);
    private static final long POLL_MILLIS = 100;

    // ponytail: one watcher thread for all statements, so cancels are sent one at a time. Add threads if
    // many requests timing out together against a slow-to-connect database delays them noticeably.
    private static final ScheduledThreadPoolExecutor watcher = new ScheduledThreadPoolExecutor(1, task -> {
        Thread thread = new Thread(task, "unipop-jdbc-interrupt-watcher");
        thread.setDaemon(true);
        return thread;
    });

    static {
        // most statements end before their first check; do not keep them queued until it is due
        watcher.setRemoveOnCancelPolicy(true);
    }

    @Override
    public void executeStart(ExecuteContext ctx) {
        Statement statement = ctx.statement();
        Thread thread = Thread.currentThread();
        // Keeps checking after a cancel: one sent just before the statement reaches the server does nothing.
        ctx.data(this, watcher.scheduleWithFixedDelay(() -> {
            if (thread.isInterrupted()) cancel(statement);
        }, POLL_MILLIS, POLL_MILLIS, TimeUnit.MILLISECONDS));
    }

    @Override
    public void end(ExecuteContext ctx) {
        Future<?> watch = (Future<?>) ctx.data(this);
        if (watch != null) watch.cancel(false);
    }

    private static void cancel(Statement statement) {
        try {
            statement.cancel();
        } catch (final SQLException | RuntimeException e) {
            logger.warn("could not cancel the statement of an interrupted thread", e);
        }
    }
}
