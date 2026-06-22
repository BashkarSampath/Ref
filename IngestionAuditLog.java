package com.bash.pi.raven.ingestion.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Ingestion audit log. State transitions are stored in stateHistory JSONB
 * as an ordered array of {state, timestamp, data}.
 *
 * Example stateHistory:
 * [
 *   {"state":"STARTED","timestamp":"2026-06-21T10:00:00"},
 *   {"state":"GCS_FETCHED","timestamp":"2026-06-21T10:00:05","bytes":12345},
 *   {"state":"PROCESSING_STARTED","timestamp":"2026-06-21T10:00:06"},
 *   {"state":"COMPLETED","timestamp":"2026-06-21T10:05:00","rows_read":50000,"rows_inserted":49950}
 * ]
 *
 * This design eliminates nullable step-status columns and provides a full
 * audit trail. Query via jsonb_array_elements() in SQL.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "ingestion_audit_log")
public class IngestionAuditLog {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    // Request

    @Column(nullable = false)
    private String bucket;

    @Column(nullable = false)
    private String objectName;

    @Column(nullable = false)
    private LocalDateTime requestReceivedAt;

    // State history: JSONB array of state transitions with timestamps and context
    // [{state, timestamp, data}]
    // Replaces: gcsFetchStatus, gcsFetchedAt, decompressionStatus, decompressedAt,
    // processingStartedAt, status, completedAt

    @Column(columnDefinition = "JSONB", nullable = false)
    private String stateHistory;

    // Summary fields (denormalized from final stateHistory entry for convenience)

    private Integer totalRowsRead;
    private Integer totalRowsInserted;
    private Integer totalRowsOrphaned;
    private Integer totalRowsFailed;
    private Long decompressedSizeBytes;

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    // Factory

    public static IngestionAuditLog start(String bucket, String objectName) {
        IngestionAuditLog log = new IngestionAuditLog();
        log.bucket = bucket;
        log.objectName = objectName;
        log.requestReceivedAt = LocalDateTime.now();
        // Initialize with STARTED state
        log.stateHistory = "[]"; // Empty array; first state appended in IngestionTx
        return log;
    }
}
