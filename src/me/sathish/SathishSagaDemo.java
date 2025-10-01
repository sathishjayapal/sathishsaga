package me.sathish;

import me.sathish.orchestrator.SathishSagaOrchestrator;

public class SathishSagaDemo {
    public static void main(String[] args) throws Exception {
        SathishSagaOrchestrator orchestrator = new SathishSagaOrchestrator();

        // 1. Successful SAGA
        orchestrator.executeSaga("MAINFRAME-101-SUCCESS");

        // 2. SAGA Fails at T3 (DS2) -> Triggers C2 and C1
        orchestrator.executeSaga("DISTRIBUTED-102-FAIL_T3");

        // 3. SAGA Fails at T2 (DS1) -> Triggers C1
        orchestrator.executeSaga("DISTRIBUTED-103-FAIL_T2");

        orchestrator.shutdown();
    }
}
