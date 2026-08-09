package com.company.pi.raven.service.db;

import com.company.pi.raven.exception.LockLostException;
import com.company.pi.raven.model.apis.IClarifyTableStatus;
import com.company.pi.raven.model.entities.IngestionEventEntity;
import com.company.pi.raven.model.entities.iclarify.StagingIClarifyNormalizedEntity;
import com.company.pi.raven.repository.IClarifyNormalizedStagingLoadRepository;
import com.company.pi.raven.repository.IngestionAuditLogRepository;
import com.company.pi.raven.repository.PipelineLockRepository;
import com.company.pi.raven.service.db.finalization.IClarifyFinalizeService;
import com.company.pi.raven.model.apis.IClarifyVerifyResponse;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.validation.ValidationException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static com.company.pi.raven.model.entities.IngestionEventEntity.Status.CREATED;

/**
 * Every operation that needs its own transaction boundary lives here, and only here.
 * REQUIRES_NEW only works across a bean boundary, so the brain and the processor call into
 * this class rather than self-invoking. Managed-entity mutations flush on commit — no explicit save.
 */
@Slf4j
@Service
public class TxManager {
    private final IngestionAuditLogRepository repository;
    private final IClarifyNormalizedStagingLoadRepository stagingLoadRepository;
    private final IClarifyFinalizeService iClarifyFinalizeService;
    private final PipelineLockRepository pipelineLockRepository;
    private final EntityManager em;
    private final int maxRetries;
    private final Duration retryCooldown;

    public TxManager(IngestionAuditLogRepository repository, IClarifyNormalizedStagingLoadRepository stagingLoadRepository,
                     IClarifyFinalizeService iClarifyFinalizeService, PipelineLockRepository pipelineLockRepository, EntityManager em,
                     @Value("${ingestion.max-retries:3}") int maxRetries,
                     @Value("${ingestion.retry-cooldown:PT5M}") Duration retryCooldown) {
        this.repository = repository;
        this.stagingLoadRepository = stagingLoadRepository;
        this.iClarifyFinalizeService = iClarifyFinalizeService;
        this.pipelineLockRepository = pipelineLockRepository;
        this.em = em;
        this.maxRetries = maxRetries;
        this.retryCooldown = retryCooldown;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void truncateStaging() {
        stagingLoadRepository.truncateStaging();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void saveBatch(List<StagingIClarifyNormalizedEntity> batch) {
        stagingLoadRepository.upsertBatch(batch, batch.size());
    }


    private long getActualRowsInStaging() {
        IClarifyTableStatus tableStatus = iClarifyFinalizeService.getTableStatus();
        if (tableStatus == null) {
            throw new ValidationException("Will not promote staging because table status could not be retrieved");
        }
        if (!tableStatus.isStagingExists()) {
            throw new ValidationException("Will not promote staging because the staging table does not exist");
        }
        if (tableStatus.getStagingCount() == null) {
            throw new ValidationException("Will not promote staging because the staging table count could not be determined");
        }
        return tableStatus.getStagingCount();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void promoteStagingToLive(long expectedRowsInStaging) {
        long actualRowsInStaging = this.getActualRowsInStaging();
        if (actualRowsInStaging != expectedRowsInStaging) {
            throw new ValidationException(String.format(Locale.ROOT, "Will not promote staging because the staging table count %d does not match the expected count %d", actualRowsInStaging, expectedRowsInStaging));
        }
        log.info("Staging table validation passed. expectedRows={}, actualRows={}", expectedRowsInStaging, actualRowsInStaging);
        iClarifyFinalizeService.swapTables();
        log.info("Staging table promoted to live. promotedRows={}", actualRowsInStaging);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public String register(String ceId, IngestionEventEntity.Payload payload) {
        try {
            Objects.requireNonNull(ceId, "ceId cannot be null");
            Objects.requireNonNull(payload, "payload cannot be null");
            IngestionEventEntity entity = new IngestionEventEntity();
            entity.setCeId(ceId);
            entity.setStatus(CREATED);
            entity.setPayload(payload);
            entity.setRetryCount(0);
            entity.getStateHistory().add(new IngestionEventEntity.StateEntry(CREATED, Instant.now(), Map.of("reason", "event registered")));
            // ensure to persist instead of save to always consider it as insert and not merge, flush before exiting try block
            em.persist(entity);
            em.flush();
            log.info("Successfully registered CloudEvent. ceId={}", ceId);
            return ceId;
        } catch (DataIntegrityViolationException ex) {
            log.warn("Duplicate CloudEvent received. ceId={}", ceId);
            ExceptionUtils.printRootCauseStackTrace(ex);
            throw ex;
        } catch (Exception ex) {
            ExceptionUtils.printRootCauseStackTrace(ex);
            throw ex;
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public IngestionEventEntity claimAndStartProcessing(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        Instant now = Instant.now();
        int updated = repository.claimAndStartProcessing(id, now);
        if (updated != 1) { //updated != 1 is preferable to updated == 0 because exactly one row must be claimed.
            throw new ObjectOptimisticLockingFailureException(IngestionEventEntity.class, id, "Event is not in a claimable status", null);
        }
        IngestionEventEntity entity = repository.findById(id).orElseThrow(() -> new EntityNotFoundException("Ingestion event not found after successful claim: " + id));
        entity.getStateHistory().add(new IngestionEventEntity.StateEntry(IngestionEventEntity.Status.PROCESSING, now, Map.of("reason", "processing started")));
        IngestionEventEntity savedEntity = repository.save(entity);
        log.info("Successfully claimed event. ceId={}", id);
        return savedEntity;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void heartbeat(String id) {
        repository.heartbeat(id, Instant.now());                         // bare UPDATE: no load, no version bump
    }

    /**
     * Replaces bare heartbeat() at every checkpoint inside the ingestion run.
     * Renews BOTH the pipeline lock's heartbeat and this event's heartbeat, and
     * checks both. Either one returning 0 rows means ownership was pulled out
     * from under this pod — admin force-release, stale-lock reclaim, or an
     * admin force-reset/dismiss on this specific event. Throws immediately;
     * no further batches, no promote, no complete happen after this call fails.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void renewOwnership(String ceId, String podId) {
        int lockRows = pipelineLockRepository.renewHeartbeat(podId);
        if (lockRows == 0) {
            throw new LockLostException("Pipeline lock no longer held. ceId=" + ceId + ", podId=" + podId);
        }
        int eventRows = repository.heartbeat(ceId, Instant.now());
        if (eventRows == 0) {
            throw new LockLostException("Ingestion event claim no longer held (status changed under us). ceId=" + ceId);
        }
    }

    /**
     * Hard stop. Called once, from the top-level catch in IngestionService,
     * when renewOwnership signals lock/claim loss. Unconditionally marks the
     * event ADMIN_DISMISSED with a note — never FAILURE_RETRYABLE, never
     * eligible for automatic retry. An admin killed this on purpose.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void haltForLockLoss(String ceId, String reason) {
        IngestionEventEntity entity = repository.findById(ceId)
                .orElseThrow(() -> new EntityNotFoundException("Event not found: " + ceId));
        Instant now = Instant.now();
        entity.setStatus(IngestionEventEntity.Status.ADMIN_DISMISSED);
        entity.setHeartbeatAt(null);
        entity.getStateHistory().add(new IngestionEventEntity.StateEntry(
                IngestionEventEntity.Status.ADMIN_DISMISSED, now,
                Map.of("type", "LOCK_LOST", "message", reason)));
        repository.saveAndFlush(entity);
        log.warn("Event halted — lock/claim lost mid-run. ceId={}, newStatus=ADMIN_DISMISSED, reason={}", ceId, reason);
    }

    /**
     * Called synchronously from the killswitch itself — not from a running pod's
     * checkpoint. Marks every event currently PROCESSING as ADMIN_DISMISSED
     * immediately, so the status is correct the instant the admin acts, and so a
     * dead/hung pod's event doesn't fall through to releaseStuckProcessing and
     * come back as retryable. This does not stop a still-alive pod's execution
     * loop by itself — that's what renewOwnership/haltForLockLoss (above) is for.
     * The two are complementary: this fixes the record, that stops the writer.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<String> haltAllInFlightForKillSwitch(String reason) {
        List<IngestionEventEntity> inFlight = repository.findByStatus(IngestionEventEntity.Status.PROCESSING);
        Instant now = Instant.now();
        List<String> haltedIds = new ArrayList<>(inFlight.size());

        for (IngestionEventEntity entity : inFlight) {
            entity.setStatus(IngestionEventEntity.Status.ADMIN_DISMISSED);
            entity.setHeartbeatAt(null);
            entity.getStateHistory().add(new IngestionEventEntity.StateEntry(
                    IngestionEventEntity.Status.ADMIN_DISMISSED, now,
                    Map.of("type", "KILLSWITCH", "message", reason)));
            repository.save(entity);
            haltedIds.add(entity.getCeId());
        }

        log.warn("Killswitch marked in-flight events ADMIN_DISMISSED immediately. count={}, ceIds={}", haltedIds.size(), haltedIds);
        return haltedIds;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void note(String ceId, String note) {
        Objects.requireNonNull(ceId, "ceId cannot be null");
        Objects.requireNonNull(note, "note cannot be null");
        IngestionEventEntity entity = repository.findById(ceId).orElseThrow(() -> new EntityNotFoundException("Event not found: " + ceId));
        entity.getStateHistory().add(new IngestionEventEntity.StateEntry(entity.getStatus(), Instant.now(), Map.of("type", "NOTE", "message", note)));
        repository.saveAndFlush(entity);
        log.info("Added note to event. ceId={}, note={}", ceId, note);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void complete(String id, List<IngestionEventEntity.IngestionResult> result) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(result, "result cannot be null");
        IngestionEventEntity entity = repository.findById(id).orElseThrow(() -> new EntityNotFoundException("Ingestion event not found: " + id));
        if (entity.getStatus() != IngestionEventEntity.Status.PROCESSING) {
            throw new ObjectOptimisticLockingFailureException(IngestionEventEntity.class, id);
        }
        Instant now = Instant.now();
        entity.setIngestionResult(result);
        entity.setStatus(IngestionEventEntity.Status.COMPLETED);
        entity.setProcessedAt(now);
        entity.setHeartbeatAt(null);
        entity.getStateHistory().add(new IngestionEventEntity.StateEntry(IngestionEventEntity.Status.COMPLETED, now, Collections.singletonMap("message", "Ingestion completed successfully")));
        repository.saveAndFlush(entity);
        log.info("Completed - Result: [{}]", entity);
    }
}
