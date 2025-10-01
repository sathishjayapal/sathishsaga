package me.sathish.orchestrator;

import me.sathish.SagaStatus;
import me.sathish.sagas.DistributedSystem1;
import me.sathish.sagas.DistributedSystem2;
import me.sathish.sagas.MainframeService;
import me.sathish.sagas.SathishSagaInterface;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

public class SathishSagaOrchestrator {
    private final ExecutorService executor = Executors.newFixedThreadPool(4); // For concurrent compensation
    private final List<SathishSagaInterface> participants = new ArrayList<>();

    public static final java.util.Map<String, List> SAGA_LOG = new java.util.concurrent.ConcurrentHashMap<>();
    // Map<TransactionId, CurrentStatus>
    public static final java.util.Map<String, SagaStatus> STATUS_LOG = new java.util.concurrent.ConcurrentHashMap<>();
    public SathishSagaOrchestrator() {
        // T1 -> T2 -> T3 sequence
        participants.add(new MainframeService());
        participants.add(new DistributedSystem1());
        participants.add(new DistributedSystem2());
    }

    private void writeToWAL(String transactionId, String message, SagaStatus status) {
        STATUS_LOG.put(transactionId, status);
        System.out.printf("[%s] *** WAL ENTRY: Status=%s, Msg='%s' ***\n", transactionId, status, message);
    }
    public String executeSaga(String transactionId) throws Exception {
        System.out.println("\n--- SAGA START: " + transactionId + " ---");
        long startTime = System.currentTimeMillis();
        // 1. Check for recovery case
        SagaStatus currentStatus = STATUS_LOG.getOrDefault(transactionId, SagaStatus.INITIATED);
        if (currentStatus == SagaStatus.RUNNING || currentStatus == SagaStatus.COMPENSATING) {
            System.out.printf("[%s] *** RECOVERY MODE: SAGA found in state %s. Initiating recovery... ***\n", transactionId, currentStatus);
            return recoverSaga(transactionId, startTime);
        }
        // Initial WAL Write
        writeToWAL(transactionId, "Transaction initiated.", SagaStatus.INITIATED);
        writeToWAL(transactionId, "Starting forward execution.", SagaStatus.RUNNING);

        // List of successful steps (names) for current run (and recovery log)
        List<String> successfulStepNames = new ArrayList<>();

        try {
            for (SathishSagaInterface step : participants) {
                step.execute(transactionId);

                // WAL: Log successful step execution (Durable Persistence)
                successfulStepNames.add(step.getName());
                SAGA_LOG.put(transactionId, new ArrayList<>(successfulStepNames)); // Commit the state
                writeToWAL(transactionId, "Step " + step.getName() + " committed.", SagaStatus.RUNNING);
            }

            // Final WAL Write on Success
            writeToWAL(transactionId, "All steps completed successfully.", SagaStatus.COMPLETED);

            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;

            System.out.printf("--- SAGA SUCCESS: %s (Time: %d ms / SLA: 3000 ms) ---\n", transactionId, totalTime);
            return "SUCCESS";

        } catch (Exception e) {
            System.out.printf("--- SAGA FAILURE: %s. Error: %s ---\n", transactionId, e.getMessage());

            // Trigger Compensation with the last known successful steps
            return executeCompensation(transactionId, successfulStepNames, startTime);
        }
    }

    /**
     * Recovers the SAGA state from the WAL and completes the workflow.
     */
    private String recoverSaga(String transactionId, long startTime) throws Exception {
        List<String> successfulStepNames = SAGA_LOG.getOrDefault(transactionId, Collections.EMPTY_LIST);
        SagaStatus status = STATUS_LOG.get(transactionId);

        if (status == SagaStatus.RUNNING) {
            // SAGA failed mid-forward execution. Re-run compensation based on the last COMMITTED step log.
            System.out.printf("[%s] Recovery: SAGA was RUNNING. Need to compensate %d steps.\n", transactionId, successfulStepNames.size());
            return executeCompensation(transactionId, successfulStepNames, startTime);
        } else if (status == SagaStatus.COMPENSATING) {
            // SAGA failed mid-compensation. Re-run compensation (relying on Idempotency).
            System.out.printf("[%s] Recovery: SAGA was COMPENSATING. Re-starting compensation for %d steps.\n", transactionId, successfulStepNames.size());
            return executeCompensation(transactionId, successfulStepNames, startTime);
        }
        // Other statuses (INITIATED, COMPLETED, ROLLED_BACK) require no action.
        return status.toString();
    }

    /**
     * Executes compensating transactions with WAL updates.
     */
    private String executeCompensation(String transactionId, List<String> successfulStepNames, long startTime) throws Exception {
        writeToWAL(transactionId, "Compensation phase initiated.", SagaStatus.COMPENSATING);
        System.out.println("Compensation phase initiated...");

        List<CompletableFuture<Void>> compensationTasks = new ArrayList<>();

        // Map names back to participants
        List<SathishSagaInterface> successfulParticipants = participants.stream()
                .filter(p -> successfulStepNames.contains(p.getName()))
                .collect(Collectors.toList());

        // Iterate backwards over successfully completed steps
        for (int i = successfulParticipants.size() - 1; i >= 0; i--) {
            SathishSagaInterface participant = successfulParticipants.get(i);

            CompletableFuture<Void> task = CompletableFuture.runAsync(() -> {
                try {
                    // C3, C2, C1 - execute compensation (relies on idempotency for recovery)
                    participant.compensate(transactionId);
                    // In a real system, you would log success for C_n here.
                } catch (Exception ex) {
                    // CRITICAL: Compensation failed. Write failure to WAL.
                    writeToWAL(transactionId, "Compensation FAILED for " + participant.getName(), SagaStatus.CRITICAL_FAILURE);
                    System.err.printf("[%s] CRITICAL ERROR: Compensation for %s failed! Manual intervention required.\n",
                            transactionId, participant.getName());
                    throw new RuntimeException("Compensation failed for " + participant.getName(), ex);
                }
            }, executor);
            compensationTasks.add(task);
        }

        try {
            CompletableFuture.allOf(compensationTasks.toArray(new CompletableFuture[0])).join();

            // Final WAL Write on successful Rollback
            writeToWAL(transactionId, "Compensation completed successfully.", SagaStatus.ROLLED_BACK);

            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;

            System.out.printf("--- SAGA ROLLED BACK: %s (Total Time: %d ms / SLA: 3000 ms) ---\n\n", transactionId, totalTime);
            return "ROLLED_BACK";
        } catch (Exception ex) {
            writeToWAL(transactionId, "Unrecoverable error during compensation.", SagaStatus.CRITICAL_FAILURE);
            System.err.printf("--- SAGA CRITICAL FAILURE: %s. A compensation step failed unrecoverably. Manual intervention required. ---\n\n", transactionId);
            return "CRITICAL_FAILURE";
        }
    }

    public void shutdown() {
        executor.shutdown();
    }

}
