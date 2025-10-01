package me.sathish;

import me.sathish.orchestrator.SathishSagaOrchestrator;

import java.util.Arrays;
import java.util.List;

import static java.util.List.*;


public class SathishSagaDemo {
    public static void main(String[] args) throws Exception {
        SathishSagaOrchestrator orchestrator = new SathishSagaOrchestrator();

        // 1. Successful SAGA
        orchestrator.executeSaga("TXN-101-SUCCESS");

        // 2. SAGA Fails at T3 (DS2) -> Triggers C2 and C1
        orchestrator.executeSaga("TXN-102-FAIL_T3");

        // --- SIMULATED CRASH POINT ---
        // If the orchestrator crashed after logging T1 and T2 success but before T3 failed,
        // the recovery logic would see the last logged state (T2 success, status RUNNING)
        // and correctly proceed to COMPENSATING phase.

        // 3. SAGA Fails at T2 (DS1) -> Triggers C1
        orchestrator.executeSaga("TXN-103-FAIL_T2");

        // 4. Test Recovery:
        // Manually prime the logs to simulate a crash during the RUNNING state
        // The SAGA completed T1 but crashed before starting T2.
        SathishSagaOrchestrator.SAGA_LOG.put("TXN-104-CRASH-RUNNING", Arrays.asList("Mainframe Service (T1)"));
        SathishSagaOrchestrator.STATUS_LOG.put("TXN-104-CRASH-RUNNING", SagaStatus.RUNNING);
        System.out.println("--- SIMULATING REBOOT AND RECOVERY ---");
        orchestrator.executeSaga("TXN-104-CRASH-RUNNING");

        orchestrator.shutdown();
    }
}
