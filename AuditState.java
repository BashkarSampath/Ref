package com.bash.pi.raven.ingestion;

/**
 * State values for the ingestion audit trail.
 * Used as keys in stateHistory JSONB array.
 *
 * Flow: STARTED -> GCS_FETCHED -> PROCESSING_STARTED -> COMPLETED
 * On error: STARTED -> [GCS_FETCH_FAILED | PROCESSING_STARTED -> FAILED]
 */
public enum AuditState {
    STARTED,
    GCS_FETCHED,
    GCS_FETCH_FAILED,
    PROCESSING_STARTED,
    COMPLETED,
    FAILED
}
