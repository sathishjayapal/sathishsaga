package me.sathish.sagas;

import java.util.concurrent.TimeUnit;

public class MainframeService implements SathishSagaInterface{

    @Override
    public String getName() { return "Mainframe Service (T1)"; }

    @Override
    public void execute(String transactionId) throws Exception {
        System.out.printf("[%s] INFO: Financial ledger entry started...\n", transactionId);
        // Simulate higher latency (e.g., MQ round-trip + CICS processing)
        TimeUnit.MILLISECONDS.sleep(1000);
        System.out.printf("[%s] SUCCESS: Financial ledger entry COMMITTED.\n", transactionId);
        // Simulate a business failure for testing T2/T3 compensation
        // if (transactionId.endsWith("FAIL_T1")) throw new RuntimeException("Mainframe business error: Invalid account.");
    }

    // Compensation: C1 - Semantically equivalent reversal (e.g., creating a credit entry)
    @Override
    public void compensate(String transactionId) throws Exception {
        System.out.printf("[%s] COMPENSATING: Executing C1 (Credit Reversal)..\n", transactionId);
        TimeUnit.MILLISECONDS.sleep(500); // Fast compensation
        System.out.printf("[%s] COMPENSATION SUCCESS: C1 completed. State rolled back.\n", transactionId);
    }
}
