package com.bash.pi.raven.ingestion;

import com.bash.pi.raven.ingestion.entity.IClarifyNormalized;
import com.bash.pi.raven.ingestion.entity.IngestionAuditLog;
import com.bash.pi.raven.ingestion.models.IngestionResult;
import com.bash.pi.raven.repository.IClarifyNormalizedRepository;
import com.bash.pi.raven.repository.IngestionAuditLogRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.UUID;

/**
 * All @Transactional(REQUIRES_NEW) operations in one place.
 *
 * WHY THIS IS A SEPARATE BEAN: Spring @Transactional works via AOP proxy â€" if
 * IngestionFlow called these methods on itself, the proxy would be bypassed and
 * REQUIRES_NEW would be silently ignored, collapsing everything into the
 * caller's transaction. This class exists for that reason alone; it is not a
 * domain boundary.
 *
 * State history is stored as a JSONB array in a single column. Each state
 * transition is appended with a timestamp and optional context data.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionTx {

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_LOCAL_DATE_TIME;

    private final IClarifyNormalizedRepository dataRepository;
    private final IngestionAuditLogRepository auditRepository;
    private final EntityManager entityManager;

    // ==========================================================================
    // BATCH SAVE
    //
    // REQUIRES_NEW: each batch commits independently. entityManager.clear()
    // after flush detaches entities so the persistence context doesn't grow
    // unbounded across batches on large files.
    // ==========================================================================

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void saveBatch(List<IClarifyNormalized> batch) {
        dataRepository.saveAll(batch);
        dataRepository.flush();
        entityManager.clear();
    }

    // ==========================================================================
    // AUDIT LOG
    // ==========================================================================

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public UUID auditStarted(String bucket, String objectName) {
        IngestionAuditLog entry = IngestionAuditLog.start(bucket, objectName);
        appendState(entry, AuditState.STARTED, null);
        auditRepository.save(entry);
        log.info("[AUDIT] STARTED id={}", entry.getId());
        return entry.getId();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void update(UUID id, AuditState state) {
        update(id, entry -> appendState(entry, state, null));
        log.info("[AUDIT] {} id={}", state, id);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void update(UUID id, AuditState state, long bytes) {
        update(id, entry -> {
            ObjectNode data = mapper.createObjectNode();
            data.put("bytes", bytes);
            appendState(entry, state, data);
        });
        log.info("[AUDIT] {} id={} bytes={}", state, id, bytes);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void complete(UUID id, IngestionResult result) {
        update(id, entry -> {
            ObjectNode data = mapper.createObjectNode();
            data.put("rows_read", result.totalRowsRead());
            data.put("rows_inserted", result.totalRowsInserted());
            data.put("rows_orphaned", result.totalRowsOrphaned());
            data.put("rows_failed", result.totalRowsFailed());
            appendState(entry, AuditState.COMPLETED, data);

            // Denormalize to summary fields for convenience
            entry.setTotalRowsRead(result.totalRowsRead());
            entry.setTotalRowsInserted((int) result.totalRowsInserted());
            entry.setTotalRowsOrphaned((int) result.totalRowsOrphaned());
            entry.setTotalRowsFailed((int) result.totalRowsFailed());
        });
        log.info("[AUDIT] COMPLETED id={} inserted={} orphaned={} failed={}",
                id, result.totalRowsInserted(), result.totalRowsOrphaned(), result.totalRowsFailed());
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void fail(UUID id, String error) {
        update(id, entry -> {
            ObjectNode data = mapper.createObjectNode();
            data.put("error", truncate(error));
            appendState(entry, AuditState.FAILED, data);

            entry.setErrorMessage(truncate(error));
        });
        log.warn("[AUDIT] FAILED id={}", id);
    }

    // ==========================================================================
    // HELPERS
    // ==========================================================================

    /**
     * Append a state transition to the stateHistory JSONB array.
     * Format: {state, timestamp, data: {…context…}}
     */
    private void appendState(IngestionAuditLog entry, AuditState state, ObjectNode data) {
        try {
            ArrayNode history = (ArrayNode) mapper.readTree(entry.getStateHistory());
            ObjectNode transition = mapper.createObjectNode();
            transition.put("state", state.name());
            transition.put("timestamp", LocalDateTime.now().format(ISO));
            if (data != null) {
                transition.set("data", data);
            }
            history.add(transition);
            entry.setStateHistory(mapper.writeValueAsString(history));
        } catch (Exception e) {
            log.error("[AUDIT] Failed to append state {} to stateHistory", state, e);
            throw new RuntimeException(e);
        }
    }

    private void update(UUID id, java.util.function.Consumer<IngestionAuditLog> mutator) {
        auditRepository.findById(id).ifPresent(entry -> {
            mutator.accept(entry);
            auditRepository.save(entry);
        });
    }

    private static String truncate(String text) {
        if (text == null) return "unknown";
        return text.length() <= 512 ? text : text.substring(0, 512) + "...";
    }
}
