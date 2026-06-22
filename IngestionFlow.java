package com.bash.pi.raven.ingestion;

import com.bash.pi.raven.gcs.GcsService;
import com.bash.pi.raven.ingestion.models.IngestCallbackRequest;
import com.bash.pi.raven.ingestion.models.IngestionResult;
import com.bash.pi.raven.repository.PostalAreaPointRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.locationtech.jts.geom.Coordinate;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Service;

import java.io.File;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Pure orchestration â€” read top to bottom, this is the whole ingestion story.
 *
 * submit() -> IngestionLockManager (same-pod + cross-pod lock) -> runIngestion()
 * runIngestion(): auditStarted -> loadPostalMap -> downloadFile -> process -> complete
 *
 * CSV parsing lives in IngestionProcessor. Lock SQL lives in IngestionLockManager.
 * Transactional audit/persistence writes live in IngestionTx.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionFlow {

    // Still reading a bundled sample file instead of calling GCS â€” same stub
    // as before the refactor, preserved as-is. Swap downloadFile() over to
    // gcsService.downloadWithChecksum() when ready.
    private static final String RESOURCE_FILE = "data/sdp/sample.csv";

    private final GcsService gcsService;
    private final PostalAreaPointRepository postalAreaPointRepository;
    private final IngestionLockManager lockManager;
    private final IngestionProcessor processor;
    private final IngestionTx tx;

    public boolean submit(IngestCallbackRequest request) {
        return lockManager.executeWithLock(() -> runIngestion(request));
    }

    private void runIngestion(IngestCallbackRequest request) {
        UUID auditId = tx.auditStarted(request.getBucket(), request.getObjectName());
        try {
            Map<String, Coordinate> postalMap = loadPostalMap();
            log.info("[INGESTION] Starting â€” source=gs://{}/{} postalCodes={}",
                    request.getBucket(), request.getObjectName(), postalMap.size());

            File csvFile = downloadFile(auditId, request);

            tx.update(auditId, AuditState.PROCESSING_STARTED);
            IngestionResult result = processor.process(csvFile, postalMap);
            tx.complete(auditId, result);
            logSummary(result);

        } catch (Exception e) {
            tx.fail(auditId, e.getMessage());
            throw new RuntimeException(e);
        }
    }

    private File downloadFile(UUID auditId, IngestCallbackRequest request) {
        try {
            File csvFile = new ClassPathResource(RESOURCE_FILE).getFile();
            // gcsService.downloadWithChecksum(request.getBucket(), request.getObjectName());
            tx.update(auditId, AuditState.GCS_FETCHED, csvFile.length());
            return csvFile;
        } catch (Exception e) {
            tx.update(auditId, AuditState.GCS_FETCH_FAILED);
            throw new RuntimeException(e);
        }
    }

    private Map<String, Coordinate> loadPostalMap() {
        return postalAreaPointRepository
                .findAllPostalCodes()
                .stream()
                .collect(Collectors.toMap(
                        p -> normalizeWhiteSpace(p.getPostalCode()),
                        p -> {
                            if (p.getLon() == null || p.getLat() == null) {
                                throw new RuntimeException("Invalid coordinate for " + p.getPostalCode());
                            }
                            return new Coordinate(p.getLon(), p.getLat());
                        },
                        (first, dup) -> {
                            log.warn("Duplicate postalCode detected â€” keeping first");
                            return first;
                        }
                ));
    }

    private String normalizeWhiteSpace(String pc) {
        return StringUtils.deleteWhitespace(pc).toUpperCase(Locale.ROOT);
    }

    private void logSummary(IngestionResult r) {
        log.info("");
        log.info("[INGESTION] SUMMARY");
        log.info("  Read      : {}", r.totalRowsRead());
        log.info("  Inserted  : {}", r.totalRowsInserted());
        log.info("  Orphaned  : {}", r.totalRowsOrphaned());
        log.info("  Failed    : {}", r.totalRowsFailed());
        log.info("");
    }
}
