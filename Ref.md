package com.company.pi.raven.exception;

/**
 * Thrown the moment a running process discovers it no longer owns the
 * pipeline lock, or its own ingestion_event claim was pulled out from
 * under it (admin force-reset/dismiss). This is never retried automatically
 * — it always results in a hard stop and ADMIN_DISMISSED.
 */
public class LockLostException extends RuntimeException {
    public LockLostException(String message) {
        super(message);
    }
}

---

package com.company.pi.raven.repository;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * The lock table IS the distributed lock. No entity, no Hibernate lifecycle — native UPDATEs.
 * tryAcquire's WHERE status='IDLE' is a DB-level compare-and-set. Heartbeat/release scope to owner_id,
 * which makes a stale (paused) pod's writes harmless: 0 rows, silent no-op. Split-brain eliminated.
 * Each method is its own short transaction so an acquired lock is immediately visible to other pods.
 *
 * CHANGED: renewHeartbeat now returns rows-affected instead of discarding it. 0 rows means this pod
 * is no longer the owner — the caller (TxManager.renewOwnership) treats that as a hard-stop signal.
 * ADDED: adminForceRelease — the admin kill switch, unconditional regardless of current owner.
 */
@Repository
public class PipelineLockRepository {

    @PersistenceContext
    private EntityManager em;

    @Transactional
    public int tryAcquire(String podId) {
        return em.createNativeQuery("""
                        UPDATE ingestion_pipeline_lock
                           SET status = 'ACTIVE', owner_id = :pod, heartbeat_at = now()
                         WHERE id = 1 AND status = 'IDLE'
                        """)
                .setParameter("pod", podId)
                .executeUpdate();                       // 1 = acquired, 0 = lost the race
    }

    /**
     * Renews the heartbeat IF this pod is still the recorded owner.
     * Returns 0 if ownership was lost — admin force-release, stale reclaim,
     * or (should never happen) another pod holding it. Callers MUST treat
     * 0 as "stop now", not log-and-continue.
     */
    @Transactional
    public int renewHeartbeat(String podId) {
        return em.createNativeQuery("""
                        UPDATE ingestion_pipeline_lock SET heartbeat_at = now()
                         WHERE id = 1 AND owner_id = :pod
                        """)
                .setParameter("pod", podId)
                .executeUpdate();
    }

    @Transactional
    public void release(String podId) {
        em.createNativeQuery("""
                        UPDATE ingestion_pipeline_lock
                           SET status = 'IDLE', owner_id = NULL, heartbeat_at = NULL
                         WHERE id = 1 AND owner_id = :pod
                        """)
                .setParameter("pod", podId)
                .executeUpdate();
    }

    @Transactional
    public void resetStaleLock(Instant staleBefore) {
        em.createNativeQuery("""
                        UPDATE ingestion_pipeline_lock
                           SET status = 'IDLE', owner_id = NULL, heartbeat_at = NULL
                         WHERE status = 'ACTIVE' AND heartbeat_at < :t
                        """)
                .setParameter("t", staleBefore)
                .executeUpdate();
    }

    /**
     * Admin kill switch — releases the lock unconditionally, regardless of
     * current owner. Any pod still mid-run will discover this on its next
     * renewHeartbeat() call (0 rows affected) and halt itself.
     */
    @Transactional
    public int adminForceRelease() {
        return em.createNativeQuery("""
                        UPDATE ingestion_pipeline_lock
                           SET status = 'IDLE', owner_id = NULL, heartbeat_at = NULL
                         WHERE id = 1
                        """)
                .executeUpdate();
    }
}

---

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

---

package com.company.pi.raven.service.db.ingestion;

import com.company.pi.raven.exception.LockLostException;
import com.company.pi.raven.mapper.SdpRowParser;
import com.company.pi.raven.model.entities.IngestionEventEntity;
import com.company.pi.raven.model.entities.iclarify.StagingIClarifyNormalizedEntity;
import com.company.pi.raven.model.etl.SdpExtract;
import com.company.pi.raven.model.projections.PAPHistoryProjection;
import com.company.pi.raven.repository.PAPRepository;
import com.company.pi.raven.service.db.TxManager;
import com.company.pi.raven.service.gcs.GcsService;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import jakarta.validation.constraints.NotNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidObjectException;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

@Slf4j
@Service
public class IngestionService {

    private static final int WGS_84_SRID = 4326;
    private static final int PROGRESS_LOG_INTERVAL = 5_000;
    private static final String GZIP_FILE_TYPE = "gz";
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory(new PrecisionModel(), WGS_84_SRID);

    private final TxManager tx;
    private final PAPRepository papRepository;
    private final GcsService gcsService;
    private final SdpRowParser sdpRowParser;
    private final int batchSize;
    private final double maxFailurePercentage;

    public IngestionService(
            PAPRepository papRepository,
            TxManager tx,
            GcsService gcsService,
            SdpRowParser sdpRowParser,
            @Value("${ingestion.batch-size:10000}") int batchSize,
            @Value("${ingestion.max-failure-percentage:15}") double maxFailurePercentage) {

        this.papRepository = papRepository;
        this.tx = tx;
        this.gcsService = gcsService;
        this.sdpRowParser = sdpRowParser;
        this.batchSize = batchSize;
        this.maxFailurePercentage = maxFailurePercentage;
    }

    public static String normalizeWhiteSpace(String value) {
        return StringUtils.upperCase(StringUtils.deleteWhitespace(StringUtils.defaultString(value)), Locale.ROOT);
    }

    /**
     * @param podId identity of the pod that holds the pipeline lock for this run.
     *              Threaded through to every checkpoint so ownership can be re-verified
     *              mid-run, not just at claim time.
     */
    public List<IngestionEventEntity.IngestionResult> processEvent(String pkId, String podId) throws IOException {
        final long ingestionStartNanos = System.nanoTime();

        log.info("Ingestion event started. ceId={}, batchSize={}, maxFailurePercentage={}", pkId, batchSize, maxFailurePercentage);

        try {
            /*
             * Step 1: Claim the ingestion event.
             */
            log.info("Claiming ingestion event. ceId={}", pkId);
            IngestionEventEntity event = tx.claimAndStartProcessing(pkId);
            if (event == null) {
                throw new IllegalStateException("claimAndStartProcessing returned null. ceId=" + pkId);
            }
            log.info("Ingestion event claimed and marked PROCESSING. ceId={}", pkId);

            /*
             * Step 2: Validate the event payload.
             */
            log.info("Reading ingestion event payload. ceId={}", pkId);
            IngestionEventEntity.Payload payload = event.getPayload();
            if (payload == null) {
                log.error("Ingestion event payload is null. ceId={}", pkId);
                throw new InvalidObjectException("Event payload must not be null. ceId=" + pkId);
            }
            log.info("Ingestion event payload retrieved. ceId={}", pkId);

            /*
             * Step 3: Validate and group the manifest.
             */
            log.info("Reading manifest file entries. ceId={}", pkId);
            List<IngestionEventEntity.ManifestFileEntry> manifest = payload.getManifestFiles();
            if (manifest == null || manifest.isEmpty()) {
                log.error("Manifest file list is null or empty. ceId={}", pkId);
                throw new InvalidObjectException("Manifest file list must not be null or empty. ceId=" + pkId);
            }
            log.info("Manifest file entries retrieved. ceId={}, manifestEntryCount={}", pkId, manifest.size());

            Map<String, List<IngestionEventEntity.ManifestFileEntry>> filesByType = manifest.stream()
                    .filter(Objects::nonNull)
                    .filter(file -> StringUtils.isNotBlank(file.getFileType()))
                    .collect(Collectors.groupingBy(file -> file.getFileType().trim().toLowerCase(Locale.ROOT)));
            log.info("Manifest files grouped by type. ceId={}, fileTypes={}", pkId, filesByType.keySet());

            /*
             * Step 4: Select and validate gzip files.
             */
            List<IngestionEventEntity.ManifestFileEntry> gzipFiles = filesByType.getOrDefault(GZIP_FILE_TYPE, Collections.emptyList());

            if (gzipFiles.isEmpty()) {
                log.error("No gzip files found in manifest. ceId={}, fileTypes={}", pkId, filesByType.keySet());
                throw new InvalidObjectException("No gzip files found in manifest. ceId=" + pkId);
            }

            log.info("Gzip manifest files selected. ceId={}, gzipFileCount={}", pkId, gzipFiles.size());
            validateGzipManifestEntries(gzipFiles);
            log.info("Gzip manifest entries validated. ceId={}, gzipFileCount={}", pkId, gzipFiles.size());

            /*
             * Step 5: Calculate the expected row count.
             */
            final long expectedRowCount = gzipFiles.stream()
                    .map(IngestionEventEntity.ManifestFileEntry::getNumberOfRows)
                    .filter(Objects::nonNull)
                    .mapToLong(Long::longValue)
                    .sum();
            log.info("Expected row count calculated. ceId={}, gzipFileCount={}, expectedRows={}", pkId, gzipFiles.size(), expectedRowCount);

            /*
             * Step 6: Load PAP history.
             */
            tx.note(pkId, "LOADING_PAP_HISTORY");
            tx.renewOwnership(pkId, podId);

            final long papHistoryStartNanos = System.nanoTime();
            Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> papHistoryMap = loadPAPHistory();
            log.info("PAP history loaded. ceId={}, postalCodeCount={}, durationMs={}", pkId, papHistoryMap.size(), elapsedMilliseconds(papHistoryStartNanos));
            tx.renewOwnership(pkId, podId);

            /*
             * Step 7: Prepare the staging table.
             */
            tx.note(pkId, "PREPARING_STAGING_TABLE");
            tx.note(pkId, "TRUNCATING_STAGING_TABLE");
            final long truncateStartNanos = System.nanoTime();
            tx.truncateStaging();
            tx.note(pkId, "TRUNCATED_STAGING_TABLE");
            log.info("Staging table truncated. ceId={}, durationMs={}", pkId, elapsedMilliseconds(truncateStartNanos));
            tx.renewOwnership(pkId, podId);

            /*
             * Step 8: Process all gzip files.
             */
            tx.note(pkId, "GCS_STREAM_STARTED");
            log.info("Starting gzip file processing. ceId={}, gzipFileCount={}, expectedRows={}", pkId, gzipFiles.size(), expectedRowCount);

            final long allFilesStartNanos = System.nanoTime();
            List<IngestionEventEntity.IngestionResult> results = new ArrayList<>(gzipFiles.size());
            for (int fileIndex = 0; fileIndex < gzipFiles.size(); fileIndex++) {
                IngestionEventEntity.ManifestFileEntry gzipFile = gzipFiles.get(fileIndex);
                IngestionEventEntity.IngestionResult fileResult = processFile(pkId, podId, gzipFile, fileIndex + 1, gzipFiles.size(), papHistoryMap);
                results.add(fileResult);
                log.info("File result added to aggregate results. ceId={}, fileNumber={}, completedFiles={}, totalFiles={}", pkId, fileIndex + 1, results.size(), gzipFiles.size());
            }
            log.info("All gzip files staged. ceId={}, filesProcessed={}, expectedFiles={}, durationMs={}", pkId, results.size(), gzipFiles.size(), elapsedMilliseconds(allFilesStartNanos));

            /*
             * Step 9: Verify staged data.
             */
            tx.note(pkId, "VERIFYING_STAGED_DATA");
            log.info("Starting staged-data verification. ceId={}, filesProcessed={}, expectedRows={}", pkId, results.size(), expectedRowCount);
            tx.renewOwnership(pkId, podId);

            final long verificationStartNanos = System.nanoTime();
            verifyStagedData(pkId, expectedRowCount, results);
            tx.note(pkId, "STAGED_DATA_VERIFIED");
            log.info("Staged-data verification passed. ceId={}, filesProcessed={}, expectedRows={}, durationMs={}", pkId, results.size(), expectedRowCount, elapsedMilliseconds(verificationStartNanos));

            /*
             * Step 10: Promote staging to live.
             * Final gate — this is the irreversible step, so ownership is re-checked
             * immediately beforehand, as close to the swap as possible.
             */
            tx.renewOwnership(pkId, podId);
            tx.note(pkId, "PROMOTING_STAGING_TO_LIVE");
            log.info("Promoting staging data to live. ceId={}, filesProcessed={}", pkId, results.size());
            final long promotionStartNanos = System.nanoTime();
            tx.promoteStagingToLive(expectedRowCount);
            tx.note(pkId, "STAGING_PROMOTED_TO_LIVE");
            log.info("Staging data promoted to live. ceId={}, durationMs={}", pkId, elapsedMilliseconds(promotionStartNanos));

            /*
             * Step 11: Complete the ingestion event.
             */
            log.info("Marking ingestion event complete. ceId={}, resultCount={}", pkId, results.size());
            tx.complete(pkId, results);
            log.info("Ingestion event completed successfully. ceId={}, filesProcessed={}, expectedRows={}, durationMs={}", pkId, results.size(), expectedRowCount, elapsedMilliseconds(ingestionStartNanos));
            return results;
        } catch (LockLostException lockLost) {
            /*
             * Hard stop, not a retryable failure. Do not run handleProcessingFailure
             * (that path is for FAILURE_RETRYABLE/POISON). Mark ADMIN_DISMISSED and
             * propagate — nothing further in this method runs after this catch.
             */
            log.warn("Ingestion halted — lock/claim lost mid-run. ceId={}, reason={}", pkId, lockLost.getMessage());
            tx.haltForLockLoss(pkId, lockLost.getMessage());
            throw lockLost;
        } catch (Exception exception) {
            log.error("Ingestion event failed. ceId={}, exceptionType={}, errorMessage={}, durationMs={}", pkId, exception.getClass().getName(), exception.getMessage(), elapsedMilliseconds(ingestionStartNanos), exception);
            handleProcessingFailure(pkId, exception);
            log.info("Propagating ingestion failure. ceId={}, exceptionType={}", pkId, exception.getClass().getName());

            if (exception instanceof IOException ioException) {
                throw ioException;
            }

            if (exception instanceof UncheckedIOException uncheckedIOException) {
                throw uncheckedIOException.getCause();
            }

            if (exception instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }

            throw new IOException("Ingestion event failed. ceId=" + pkId, exception);
        }
    }

    private void validateGzipManifestEntries(List<IngestionEventEntity.ManifestFileEntry> gzipFiles) throws InvalidObjectException {
        for (IngestionEventEntity.ManifestFileEntry file : gzipFiles) {
            if (file == null) {
                throw new InvalidObjectException("Gzip manifest entry must not be null");
            }

            if (StringUtils.isBlank(file.getGcsPath())) {
                throw new InvalidObjectException("Gzip manifest entry has a blank GCS path");
            }

            if (file.getNumberOfRows() == null) {
                throw new InvalidObjectException("Gzip manifest entry has no row count: " + file.getGcsPath());
            }

            if (file.getNumberOfRows() < 0) {
                throw new InvalidObjectException("Gzip manifest entry has a negative row count: " + file.getGcsPath());
            }
        }
    }

    private IngestionEventEntity.IngestionResult processFile(
            String ceId,
            String podId,
            IngestionEventEntity.ManifestFileEntry gzipFile,
            int fileNumber,
            int totalFiles,
            Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> papHistoryMap) {

        String gcsPath = gzipFile.getGcsPath();
        String fileType = gzipFile.getFileType();
        Long expectedRows = gzipFile.getNumberOfRows();

        log.info("Preparing gzip file. ceId={}, fileNumber={}, totalFiles={}, gcsPath={}, fileType={}, expectedRows={}", ceId, fileNumber, totalFiles, gcsPath, fileType, expectedRows);

        String bucket = gcsService.getBucketFromGSPath(gcsPath);
        String object = gcsService.getObjectFromGSPath(gcsPath);

        log.info("GCS location resolved. ceId={}, fileNumber={}, bucket={}, object={}", ceId, fileNumber, bucket, object);

        tx.note(ceId, "PROCESSING_FILE_" + fileNumber + "_OF_" + totalFiles + "-" + object);
        tx.renewOwnership(ceId, podId);

        log.info("Starting gzip object stream. ceId={}, fileNumber={}, totalFiles={}, bucket={}, object={}, expectedRows={}", ceId, fileNumber, totalFiles, bucket, object, expectedRows);

        final long fileStartNanos = System.nanoTime();

        IngestionEventEntity.IngestionResult fileResult = gcsService.streamObject(
                bucket,
                object,
                inputStream -> processGzipObject(inputStream, papHistoryMap, ceId, podId, bucket, object, fileType, expectedRows));

        if (fileResult == null) {
            throw new IllegalStateException("File processing returned null result. ceId=" + ceId + ", object=" + object);
        }

        log.info("Gzip file staged successfully. ceId={}, fileNumber={}, totalFiles={}, object={}, expectedRows={}, rowsRead={}, rowsInserted={}, orphanedRows={}, failedRows={}, durationMs={}", ceId, fileNumber, totalFiles, object, fileResult.getExpectedRows(), fileResult.getTotalRowsRead(), fileResult.getTotalRowsInserted(), fileResult.getTotalRowsOrphaned(), fileResult.getTotalRowsFailed(), elapsedMilliseconds(fileStartNanos));

        tx.renewOwnership(ceId, podId);

        return fileResult;
    }

    private IngestionEventEntity.IngestionResult processGzipObject(
            InputStream inputStream,
            Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> papHistoryMap,
            String ceId,
            String podId,
            String bucket,
            String object,
            String fileType,
            Long numberOfRows) {

        try (GZIPInputStream gzipInputStream = new GZIPInputStream(new BufferedInputStream(inputStream))) {
            return processCsvStream(gzipInputStream, papHistoryMap, ceId, podId, bucket, object, fileType, numberOfRows);
        } catch (IOException exception) {
            throw new UncheckedIOException("Unable to process gzip object: gs://" + bucket + "/" + object, exception);
        }
    }

    private IngestionEventEntity.IngestionResult processCsvStream(
            InputStream inputStream,
            Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> papHistoryMap,
            String ceId,
            String podId,
            String bucket,
            String object,
            String fileType,
            Long numberOfRows) {

        log.info("CSV processing started. ceId={}, batchSize={}, postalCodeCount={}", ceId, batchSize, papHistoryMap.size());

        if (batchSize <= 0) {
            throw new IllegalStateException("ingestion.batch-size must be greater than zero");
        }

        ProcessingStats stats = new ProcessingStats();
        Map<String, StagingIClarifyNormalizedEntity> batch = new LinkedHashMap<>(batchSize);

        CsvSchema schema = CsvSchema.emptySchema().withHeader().withColumnSeparator(',');
        CsvMapper csvMapper = new CsvMapper();

        try (MappingIterator<SdpExtract> iterator = csvMapper.readerFor(SdpExtract.class).with(schema).readValues(inputStream)) {
            while (iterator.hasNext()) {
                long rowNumber = stats.rowsRead + 1;

                try {
                    SdpExtract row = iterator.next();
                    stats.rowsRead = rowNumber;

                    if (stats.rowsRead % PROGRESS_LOG_INTERVAL == 0) {
                        log.info("Progress. ceId={}, rowsRead={}, rowsAccepted={}, rowsInserted={}, orphanedRows={}, failedRows={}, duplicateCount={}, batchesFlushed={}", ceId, stats.rowsRead, stats.rowsAccepted, stats.rowsInserted, stats.orphanedRows, stats.failedRows, stats.duplicateCount, stats.batchesFlushed);
                    }

                    StagingIClarifyNormalizedEntity normalized = convertSDPRowToIClarifyNormalized(row, rowNumber);
                    NavigableMap<LocalDate, PAPHistoryProjection> papHistoryByDate = papHistoryMap.get(normalized.getPostalCode());

                    if (papHistoryByDate == null || papHistoryByDate.isEmpty()) {
                        stats.missingPostalCodeRows++;
                        stats.orphanedRows++;
                        continue;
                    }

                    LocalDate valuationDate = normalized.getValuationAsOf().toLocalDate();
                    PAPHistoryProjection matchingPapHistory = this.findMatchingPapHistory(papHistoryByDate, valuationDate, stats);

                    if (matchingPapHistory.getLatitude() == null || matchingPapHistory.getLongitude() == null) {
                        stats.failedRows++;
                        log.error("PAP history has no coordinates. ceId={}, rowNumber={}, postalCode={}, valuationDate={}", ceId, rowNumber, normalized.getPostalCode(), valuationDate);
                        continue;
                    }

                    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(matchingPapHistory.getLongitude(), matchingPapHistory.getLatitude()));
                    point.setSRID(WGS_84_SRID);
                    normalized.setPoint(point);

                    StagingIClarifyNormalizedEntity existingEntity = batch.putIfAbsent(normalized.getId(), normalized);

                    if (existingEntity != null) {
                        stats.duplicateCount++;
                        stats.failedRows++;
                        log.error("Duplicate normalized ID detected in batch. ceId={}, rowNumber={}, entityId={}, existingPostalCode={}, newPostalCode={}", ceId, rowNumber, normalized.getId(), existingEntity.getPostalCode(), normalized.getPostalCode());
                        continue;
                    }

                    stats.rowsAccepted++;
                } catch (Exception badRow) {
                    /*
                     * If iterator.next() fails, the row was still attempted,
                     * so include it in rowsRead.
                     */
                    stats.rowsRead = Math.max(stats.rowsRead, rowNumber);
                    stats.failedRows++;

                    log.error("Failed row. ceId={}, rowNumber={}, error={}", ceId, rowNumber, badRow.getMessage(), badRow);
                }

                if (batch.size() >= batchSize) {
                    flushBatch(batch, ceId, podId, stats, false);
                }
            }

            flushBatch(batch, ceId, podId, stats, true);
        } catch (IOException exception) {
            log.error("CSV processing failed. ceId={}", ceId, exception);
            throw new UncheckedIOException(exception);
        }

        double failurePercentage = calculateFailurePct(stats.rowsInserted, stats.orphanedRows, stats.failedRows);

        log.info("Ingestion summary. ceId={}, rowsRead={}, rowsAccepted={}, rowsInserted={}, orphanedRows={}, failedRows={}, duplicateCount={}, batchesFlushed={}, failurePct={}", ceId, stats.rowsRead, stats.rowsAccepted, stats.rowsInserted, stats.orphanedRows, stats.failedRows, stats.duplicateCount, stats.batchesFlushed, failurePercentage);
        log.info("Orphan and fallback breakdown. ceId={}, missingPostalCodeRows={}, noMatchingIntervalRows={}, futureIntervalFallbackRows={}, oldestFallbackRows={}", ceId, stats.missingPostalCodeRows, stats.noMatchingIntervalRows, stats.futureIntervalFallbackRows, stats.oldestFallbackRows);

        if (numberOfRows != null && numberOfRows != stats.rowsRead) {
            log.warn("Manifest row count differs from actual row count. ceId={}, object={}, expectedRows={}, actualRows={}", ceId, object, numberOfRows, stats.rowsRead);
        }

        return IngestionEventEntity.IngestionResult.builder()
                .bucket(bucket)
                .object(object)
                .fileType(fileType)
                .expectedRows(numberOfRows)
                .totalRowsRead(stats.rowsRead)
                .totalRowsInserted(stats.rowsInserted)
                .totalRowsOrphaned(stats.orphanedRows)
                .totalRowsFailed(stats.failedRows)
                .build();
    }

    private @NotNull StagingIClarifyNormalizedEntity convertSDPRowToIClarifyNormalized(SdpExtract row, long rowNumber) throws Exception {
        if (row == null) {
            throw new IllegalArgumentException("CSV row is null at row=" + rowNumber);
        }

        row.setPostalCode(normalizeWhiteSpace(row.getPostalCode()));

        if (row.getPostalCode().isBlank()) {
            throw new IllegalArgumentException("Postal code is blank at row=" + rowNumber);
        }

        StagingIClarifyNormalizedEntity entity = this.sdpRowParser.parse(row, rowNumber, row.getVersion());

        if (entity == null) {
            throw new IllegalStateException("Parser returned null at row=" + rowNumber + ", version=" + row.getVersion());
        }

        entity.setPostalCode(normalizeWhiteSpace(entity.getPostalCode()));

        if (entity.getPostalCode().isBlank()) {
            throw new IllegalArgumentException("Normalized postal code is blank at row=" + rowNumber);
        }

        if (entity.getId() == null) {
            throw new IllegalArgumentException("Normalized entity ID is null at row=" + rowNumber);
        }

        if (entity.getValuationAsOf() == null) {
            throw new IllegalArgumentException("valuationAsOf is null at row=" + rowNumber);
        }

        return entity;
    }

    public Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> loadPAPHistory() {
        List<PAPHistoryProjection> rows = this.papRepository.getAllPAPHistory();

        if (rows == null) {
            throw new IllegalStateException("PAP repository returned a null history list");
        }

        Map<String, NavigableMap<LocalDate, PAPHistoryProjection>> historyMap = new HashMap<>();

        for (PAPHistoryProjection row : rows) {
            if (row == null || StringUtils.isBlank(row.getPostalCode()) || row.getValidFrom() == null) {
                continue;
            }

            String postalCode = normalizeWhiteSpace(row.getPostalCode());
            NavigableMap<LocalDate, PAPHistoryProjection> history = historyMap.computeIfAbsent(postalCode, ignored -> new TreeMap<>());

            history.merge(row.getValidFrom(), row, this::selectPreferredHistoryRecord);
        }

        log.info("Loaded PAP history. inputRowCount={}, postalCodeCount={}", rows.size(), historyMap.size());

        return historyMap;
    }

    private PAPHistoryProjection findMatchingPapHistory(
            NavigableMap<LocalDate, PAPHistoryProjection> papHistoryByDate,
            LocalDate valuationDate,
            ProcessingStats stats) {

        Map.Entry<LocalDate, PAPHistoryProjection> matchingEntry = papHistoryByDate.floorEntry(valuationDate);

        if (matchingEntry != null) {
            PAPHistoryProjection candidate = matchingEntry.getValue();

            if (candidate.getValidTo() == null || !valuationDate.isAfter(candidate.getValidTo())) {
                return candidate;
            }
        }

        stats.noMatchingIntervalRows++;

        Map.Entry<LocalDate, PAPHistoryProjection> oldestEntry = papHistoryByDate.firstEntry();

        if (valuationDate.isBefore(oldestEntry.getKey())) {
            stats.futureIntervalFallbackRows++;
        }

        stats.oldestFallbackRows++;

        /*
         * Preserve the existing behavior: when no interval matches,
         * use the oldest PAP history entry.
         *
         * Remove this fallback if interval gaps should instead result
         * in orphaned rows.
         */
        return oldestEntry.getValue();
    }

    private PAPHistoryProjection selectPreferredHistoryRecord(PAPHistoryProjection first, PAPHistoryProjection second) {
        /*
         * Duplicate validFrom values require a deterministic merge strategy.
         * Prefer the record with the later validTo date. A null validTo is
         * treated as open-ended and therefore preferred.
         */
        if (first.getValidTo() == null) {
            return first;
        }

        if (second.getValidTo() == null) {
            return second;
        }

        return second.getValidTo().isAfter(first.getValidTo()) ? second : first;
    }

    private void flushBatch(
            Map<String, StagingIClarifyNormalizedEntity> batch,
            String ceId,
            String podId,
            ProcessingStats stats,
            boolean finalBatch) {

        if (batch.isEmpty()) {
            return;
        }

        long batchNumber = stats.batchesFlushed + 1;
        int currentBatchSize = batch.size();

        log.info("Flushing {}. ceId={}, batchNumber={}, batchSize={}", finalBatch ? "final batch" : "batch", ceId, batchNumber, currentBatchSize);

        List<StagingIClarifyNormalizedEntity> entities = new ArrayList<>(batch.values());
        flush(entities, ceId, podId);

        /*
         * Update metrics only after saveBatch returns successfully.
         */
        stats.rowsInserted += currentBatchSize;
        stats.batchesFlushed++;
        batch.clear();

        log.info("{} flushed. ceId={}, batchNumber={}, batchSize={}, rowsRead={}, rowsAccepted={}, rowsInserted={}, orphanedRows={}, failedRows={}, duplicateCount={}", finalBatch ? "Final batch" : "Batch", ceId, batchNumber, currentBatchSize, stats.rowsRead, stats.rowsAccepted, stats.rowsInserted, stats.orphanedRows, stats.failedRows, stats.duplicateCount);
    }

    private void flush(List<StagingIClarifyNormalizedEntity> batch, String ceId, String podId) {
        if (batch.isEmpty()) {
            return;
        }

        log.info("Saving batch. ceId={}, batchSize={}, firstId={}, lastId={}", ceId, batch.size(), batch.get(0).getId(), batch.get(batch.size() - 1).getId());

        tx.saveBatch(batch);
        /*
         * This is the mid-run checkpoint that matters most: it already fires once
         * per batch (default batchSize=10000 rows), so lock/claim loss is detected
         * within one batch's worth of streaming — not after the whole file, and
         * not only at file/promote boundaries.
         */
        tx.renewOwnership(ceId, podId);
    }

    private void verifyStagedData(
            String ceId,
            long expectedRowCount,
            List<IngestionEventEntity.IngestionResult> results) {

        if (results == null || results.isEmpty()) {
            throw new IllegalStateException("No ingestion results available for staged-data verification. ceId=" + ceId);
        }

        long totalRowsRead = 0L;
        long totalRowsInserted = 0L;
        long totalRowsOrphaned = 0L;
        long totalRowsFailed = 0L;

        /*
         * Aggregate all result metrics in one pass.
         */
        for (IngestionEventEntity.IngestionResult result : results) {
            if (result == null) {
                throw new IllegalStateException("Null ingestion result encountered during staged-data verification. ceId=" + ceId);
            }

            totalRowsRead += Objects.requireNonNullElse(result.getTotalRowsRead(), 0L);
            totalRowsInserted += Objects.requireNonNullElse(result.getTotalRowsInserted(), 0L);
            totalRowsOrphaned += Objects.requireNonNullElse(result.getTotalRowsOrphaned(), 0L);
            totalRowsFailed += Objects.requireNonNullElse(result.getTotalRowsFailed(), 0L);
        }

        /*
         * Verify that the actual number of rows read matches the manifest.
         */
        if (totalRowsRead != expectedRowCount) {
            log.error("Manifest total row count differs from actual total. ceId={}, expectedRows={}, actualRows={}", ceId, expectedRowCount, totalRowsRead);
            throw new IllegalStateException(String.format(Locale.ROOT, "Manifest row count mismatch [ceId=%s, expected=%d, actual=%d]", ceId, expectedRowCount, totalRowsRead));
        }

        log.info("Manifest row count verified. ceId={}, expectedRows={}, actualRows={}", ceId, expectedRowCount, totalRowsRead);

        /*
         * Verify that every row read belongs to exactly one result category.
         */
        long categorizedRows = totalRowsInserted + totalRowsOrphaned + totalRowsFailed;

        if (categorizedRows != totalRowsRead) {
            throw new IllegalStateException(String.format(Locale.ROOT, "Aggregate row accounting mismatch [read=%d, inserted=%d, orphaned=%d, failed=%d]", totalRowsRead, totalRowsInserted, totalRowsOrphaned, totalRowsFailed));
        }

        /*
         * Verify the overall ingestion quality threshold.
         */
        double failurePercentage = calculateFailurePct(totalRowsInserted, totalRowsOrphaned, totalRowsFailed);

        log.info("Overall ingestion quality summary. ceId={}, filesProcessed={}, rowsRead={}, rowsInserted={}, orphanedRows={}, failedRows={}, failurePct={}", ceId, results.size(), totalRowsRead, totalRowsInserted, totalRowsOrphaned, totalRowsFailed, failurePercentage);

        verifyQualityGate(failurePercentage, totalRowsRead, totalRowsInserted, totalRowsOrphaned, totalRowsFailed);
    }

    private double calculateFailurePct(long rowsInserted, long orphanedRows, long failedRows) {
        long processed = rowsInserted + orphanedRows + failedRows;

        if (processed == 0L) {
            return 0.0;
        }

        return ((double) (orphanedRows + failedRows) / processed) * 100.0;
    }

    private void verifyQualityGate(
            double failurePercentage,
            long rowsRead,
            long rowsInserted,
            long orphanedRows,
            long failedRows) {

        if (!Double.isFinite(maxFailurePercentage) || maxFailurePercentage < 0.0 || maxFailurePercentage > 100.0) {
            throw new IllegalStateException("ingestion.max-failure-percentage must be between 0 and 100");
        }

        if (failurePercentage > maxFailurePercentage) {
            throw new IllegalStateException(String.format(Locale.ROOT, "Failure rate %.2f%% exceeded threshold %.2f%% [read=%d, inserted=%d, orphaned=%d, failed=%d]", failurePercentage, maxFailurePercentage, rowsRead, rowsInserted, orphanedRows, failedRows));
        }
    }

    private void handleProcessingFailure(String pkId, Exception exception) {
        log.error("Ingestion event failed during processing. ceId={}", pkId, exception);

        Throwable rootCause = ExceptionUtils.getRootCause(exception);
        Throwable auditException = rootCause != null ? rootCause : exception;

        try {
            tx.note(pkId, ExceptionUtils.getStackTrace(auditException));
        } catch (Exception noteException) {
            exception.addSuppressed(noteException);
            log.error("Unable to record ingestion failure. ceId={}", pkId, noteException);
        }
    }

    private long elapsedMilliseconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }

    private static final class ProcessingStats {
        private long rowsRead;
        private long rowsAccepted;
        private long rowsInserted;
        private long orphanedRows;
        private long failedRows;
        private long duplicateCount;
        private long batchesFlushed;
        private long missingPostalCodeRows;
        private long noMatchingIntervalRows;
        private long futureIntervalFallbackRows;
        private long oldestFallbackRows;
    }
}

---

package com.company.pi.raven.service.db.admin;

import com.company.pi.raven.constants.PossibleResponseCodes;
import com.company.pi.raven.exception.LockLostException;
import com.company.pi.raven.exception.model.ServiceException;
import com.company.pi.raven.model.apis.ManualIngestionResultResponse;
import com.company.pi.raven.model.apis.Metadata;
import com.company.pi.raven.model.apis.StandardSuccessResponse;
import com.company.pi.raven.model.entities.IngestionEventEntity;
import com.company.pi.raven.repository.IngestionAuditLogRepository;
import com.company.pi.raven.repository.PipelineLockRepository;
import com.company.pi.raven.service.db.ingestion.IngestionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import javax.management.OperationsException;
import java.io.IOException;

@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionOrchestratorService {
    private final IngestionAdminService ingestionAdminService;
    private final PipelineLockRepository pipelineLockRepository;
    private final IngestionAuditLogRepository ingestionAuditLogRepository;
    private final IngestionService ingestionService;

    public ManualIngestionResultResponse triggerIngestion(String eventId, String podId, String path, String requestId) throws OperationsException {
        if (pipelineLockRepository.tryAcquire(podId) == 0) {
            log.warn("[RequestId: {}] Manual ingestion rejected. ceId={}, reason=LOCK_NOT_ACQUIRED, podId={}", requestId, eventId, podId);
            throw new OperationsException("lost the CAS — another pod is draining");
        }
        try {
            if (ingestionAuditLogRepository.existsByStatus(IngestionEventEntity.Status.FAILURE_POISON)) {
                log.warn("[RequestId: {}] Manual ingestion rejected. ceId={}, reason=FAILURE_POISON_PRESENT", requestId, eventId);
                throw new OperationsException("FAILURE_POISON present — halting until an admin resets/dismisses every poison record");
            }
            var result = ingestionService.processEvent(eventId, podId);
            log.info("[RequestId: {}] Manual ingestion completed successfully. ceId={}", requestId, eventId);

            Metadata metadata = Metadata.create(path, requestId, 200);
            return ManualIngestionResultResponse.builder()
                    .ingestionResult(result)
                    .metadata(metadata)
                    .build();
        } catch (LockLostException lockLost) {
            log.warn("[RequestId: {}] Manual ingestion halted. ceId={}, reason=LOCK_LOST, detail={}", requestId, eventId, lockLost.getMessage());
            throw new OperationsException("Ingestion halted: pipeline lock was released mid-run. Event marked ADMIN_DISMISSED.");
        } catch (IOException e) {
            log.error("[RequestId: {}] Manual ingestion failed. ceId={}", requestId, eventId, e);
            throw new RuntimeException(e);
        } finally {
            pipelineLockRepository.release(podId);
            log.info("Pipeline lock released. podId={}", podId);
        }
    }

    public StandardSuccessResponse reset(String eventId, String path, String requestId) {
        boolean applied = ingestionAdminService.adminReset(eventId);
        if (!applied) {
            throw new ServiceException(PossibleResponseCodes.CONFLICT, null, "Event is not in FAILURE_POISON status.", null);
        }
        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message("Reset successful")
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }

    public StandardSuccessResponse forceReset(String eventId, String path, String requestId) {
        ingestionAdminService.adminResetForce(eventId);
        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message("Force Reset successful")
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }

    public StandardSuccessResponse dismiss(String eventId, String path, String requestId) {
        boolean applied = ingestionAdminService.adminDismiss(eventId);
        if (!applied) {
            throw new ServiceException(PossibleResponseCodes.CONFLICT, null, "Event is not in FAILURE_POISON status.", null);
        }
        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message("Event dismissed")
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }

    public StandardSuccessResponse forceDismiss(String eventId, String path, String requestId) {
        ingestionAdminService.adminDismissForce(eventId);
        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message("Event force dismissed")
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }

    /**
     * Admin kill switch. Unconditionally frees the pipeline lock regardless of
     * current owner. Any pod mid-run discovers this at its next checkpoint
     * (every batch flush, file boundary, or the pre-promote gate — see
     * IngestionService/TxManager.renewOwnership) and halts itself immediately:
     * TxManager.haltForLockLoss marks the event ADMIN_DISMISSED with a note.
     * Nothing proceeds past that point — no further batches, no promote, no complete.
     */
    public StandardSuccessResponse forceReleaseLock(String path, String requestId) {
        int released = pipelineLockRepository.adminForceRelease();
        log.warn("[RequestId: {}] Admin force-released pipeline lock. rowsAffected={}", requestId, released);
        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message("Pipeline lock released. Any in-flight run will halt at its next checkpoint and be marked ADMIN_DISMISSED.")
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }
}

