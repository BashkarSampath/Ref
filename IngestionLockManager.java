package com.bash.pi.raven.ingestion;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Concurrency protection only â€” no business logic.
 *
 * Layer 1 (same-pod guard): AtomicBoolean.compareAndSet â€” if this JVM is
 * already processing, executeWithLock() returns false immediately, no DB
 * call, no lock contention.
 *
 * Layer 2 (cross-pod guard): pg_try_advisory_lock â€” non-blocking, tied to
 * the JDBC connection, releases automatically when the connection closes
 * (no orphan-lock risk). Two SQL calls, no schema migration â€” why this was
 * chosen over ShedLock.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionLockManager {

    private static final long ADVISORY_LOCK_KEY = 12345L;

    private final DataSource dataSource;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ExecutorService executor = Executors.newSingleThreadExecutor(
            r -> new Thread(r, "ingestion-thread"));

    /**
     * Returns true if the task was accepted and scheduled off the calling
     * thread (caller responds 202). Returns false synchronously if a job is
     * already running in this JVM (caller responds 409).
     *
     * The task only actually runs once the cross-pod advisory lock is
     * acquired; if another pod holds it, the task is skipped (logged).
     */
    public boolean executeWithLock(Runnable task) {
        if (!running.compareAndSet(false, true)) {
            log.warn("[INGESTION] Rejected â€” already running in this JVM");
            return false;
        }
        executor.submit(() -> {
            try (Connection conn = dataSource.getConnection()) {
                if (!tryAcquireLock(conn)) {
                    log.warn("[INGESTION] Advisory lock not acquired â€” another pod is running");
                    return;
                }
                try {
                    task.run();
                } finally {
                    releaseLock(conn);
                }
            } catch (Exception e) {
                log.error("[INGESTION] Job failed", e);
            } finally {
                running.set(false);
            }
        });
        return true;
    }

    private boolean tryAcquireLock(Connection conn) throws SQLException {
        try (var stmt = conn.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            stmt.setLong(1, ADVISORY_LOCK_KEY);
            try (var rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private void releaseLock(Connection conn) {
        try (var stmt = conn.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            stmt.setLong(1, ADVISORY_LOCK_KEY);
            stmt.execute();
        } catch (SQLException e) {
            log.error("[INGESTION] Lock release failed â€” releases on connection close anyway", e);
        }
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
