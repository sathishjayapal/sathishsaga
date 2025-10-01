package me.sathish.orchestrator;

import me.sathish.sagas.DistributedSystem1;
import me.sathish.sagas.DistributedSystem2;
import me.sathish.sagas.MainframeService;
import me.sathish.sagas.SathishSagaInterface;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SathishSagaOrchestrator {
    private final ExecutorService executor = Executors.newFixedThreadPool(4); // For concurrent compensation
    private final List<SathishSagaInterface> participants = new ArrayList<>();

    public SathishSagaOrchestrator() {
        // T1 -> T2 -> T3 sequence
        participants.add(new MainframeService());
        participants.add(new DistributedSystem1());
        participants.add(new DistributedSystem2());
    }
    public String executeSaga(String transactionId) throws Exception {
        System.out.println("--- SAGA START: " + transactionId + " ---");
        long startTime = System.currentTimeMillis();

        // List of successful participants to compensate in case of failure
        List<SathishSagaInterface> successfulSteps = new ArrayList<>();

        try {
            for (SathishSagaInterface step : participants) {
                step.execute(transactionId);
                successfulSteps.add(step); // Log successful step
            }

            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;

            System.out.printf("--- SAGA SUCCESS: %s (Time: %d ms / SLA: 3000 ms) ---\n\n", transactionId, totalTime);
            return "SUCCESS";

        } catch (Exception e) {
            System.out.printf("--- SAGA FAILURE: %s. Error at %s: %s ---\n",
                    transactionId, successfulSteps.size() < participants.size() ? participants.get(successfulSteps.size()).getName() : "Unknown", e.getMessage());

            // Execute compensation for all successful steps in reverse order
            return executeCompensation(transactionId, successfulSteps, startTime);
        }
    }
    private String executeCompensation(String transactionId, List<SathishSagaInterface> successfulSteps, long startTime) throws Exception {
        System.out.println("Compensation phase initiated...");

        List<CompletableFuture<Void>> compensationTasks = new ArrayList<>();

        // Iterate backwards over successfully completed steps
        for (int i = successfulSteps.size() - 1; i >= 0; i--) {
            SathishSagaInterface participant = successfulSteps.get(i);

            // Use CompletableFuture for parallel execution of compensations
            CompletableFuture<Void> task = CompletableFuture.runAsync(() -> {
                try {
                    // C3, C2, C1 - execute compensation
                    participant.compensate(transactionId);
                } catch (Exception ex) {
                    System.err.printf("[%s] CRITICAL ERROR: Compensation for %s failed! Requires manual intervention. Error: %s\n",
                            transactionId, participant.getName(), ex.getMessage());
                    throw new RuntimeException("Compensation failed for " + participant.getName(), ex);
                }
            }, executor);
            compensationTasks.add(task);
        }

        // Wait for all compensations to complete.
        // We use ALL_OF to benefit from the parallel execution.
        try {
            CompletableFuture.allOf(compensationTasks.toArray(new CompletableFuture[0])).join();

            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;

            // The success time includes the original transaction time + compensation time.
            System.out.printf("--- SAGA ROLLED BACK: %s (Total Time: %d ms / SLA: 3000 ms) ---\n\n", transactionId, totalTime);
            return "ROLLED_BACK";
        } catch (Exception ex) {
            System.err.printf("--- SAGA CRITICAL FAILURE: %s. A compensation step failed unrecoverably. Manual intervention required. ---\n\n", transactionId);
            return "CRITICAL_FAILURE";
        }
    }

    public void shutdown() {
        executor.shutdown();
    }

}
