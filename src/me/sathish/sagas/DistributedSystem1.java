package me.sathish.sagas;

import java.util.concurrent.TimeUnit;

public class DistributedSystem1 implements SathishSagaInterface {
    @Override
    public String getName() {
        return "Distributed System 1 (T2)";
    }

    @Override
    public void execute(String transactionId) throws Exception {
        System.out.printf("[%s] INFO: External Record Creation started...\n", transactionId);
        TimeUnit.MILLISECONDS.sleep(300);

        // Simulate a failure at T2 to trigger C1
        if (transactionId.endsWith("FAIL_T2")) {
            System.out.printf("[%s] ERROR: T2 failed. Triggering C1 rollback.\n", transactionId);
            throw new RuntimeException("DS1 failure: Resource allocation failed.");
        }

        System.out.printf("[%s] SUCCESS: External Record Created and COMMITTED.\n", transactionId);
    }

    // Compensation: C2 - Mark record as 'Canceled'
    @Override
    public void compensate(String transactionId) throws Exception {
        System.out.printf("[%s] COMPENSATING: Executing C2 (Marking record 'Canceled').\n", transactionId);
        TimeUnit.MILLISECONDS.sleep(200);
        System.out.printf("[%s] COMPENSATION SUCCESS: C2 completed.\n", transactionId);
    }
}
