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
import com.company.pi.raven.service.db.TxManager;
import com.company.pi.raven.service.db.ingestion.IngestionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import javax.management.OperationsException;
import java.io.IOException;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class IngestionOrchestratorService {
    private final IngestionAdminService ingestionAdminService;
    private final PipelineLockRepository pipelineLockRepository;
    private final IngestionAuditLogRepository ingestionAuditLogRepository;
    private final IngestionService ingestionService;
    private final TxManager tx;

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
     * Admin kill switch. Does two things, in this order:
     *
     * 1. Marks whatever event is currently PROCESSING as ADMIN_DISMISSED
     *    immediately (TxManager.haltAllInFlightForKillSwitch) — synchronous,
     *    doesn't wait for the pod to notice. This is what makes the status
     *    correct right away, and what saves a dead/hung pod's event from
     *    later falling through to releaseStuckProcessing and coming back
     *    as retryable.
     * 2. Releases the pipeline lock unconditionally. If the pod is still
     *    alive, it discovers the loss at its next checkpoint (every batch
     *    flush, file boundary, or the pre-promote gate — see
     *    IngestionService/TxManager.renewOwnership) and stops executing —
     *    no further batches, no promote, no complete. This is what actually
     *    halts the writer; step 1 alone does not stop a live pod's writes.
     */
    public StandardSuccessResponse killSwitch(String path, String requestId) {
        List<String> haltedEventIds = tx.haltAllInFlightForKillSwitch(
                "Admin killswitch invoked. requestId=" + requestId);
        int lockRowsReleased = pipelineLockRepository.adminForceRelease();

        log.warn("[RequestId: {}] Admin invoked pipeline killswitch. lockRowsReleased={}, eventsMarkedAdminDismissed={}",
                requestId, lockRowsReleased, haltedEventIds);

        String message = haltedEventIds.isEmpty()
                ? "Pipeline lock released. No event was PROCESSING at the time."
                : "Pipeline lock released. Marked ADMIN_DISMISSED immediately: " + haltedEventIds;

        return StandardSuccessResponse.builder()
                .status("SUCCESS")
                .message(message)
                .metadata(Metadata.create(path, requestId, 200))
                .build();
    }
}
