package me.sathish.sagas;

import java.util.concurrent.TimeUnit;

public class DistributedSystem2 implements SathishSagaInterface{
    @Override
    public String getName() { return "Distributed System 2 (T3)"; }

    @Override
    public void execute(String transactionId) throws Exception {
        System.out.printf("[%s] INFO: DistributedSystem2 update started...\n", transactionId);
        TimeUnit.MILLISECONDS.sleep(200);

        // Simulate a failure at T3 to trigger C2 and C1
        if (transactionId.endsWith("FAIL_T3")) {
            System.out.printf("[%s] ERROR: T3 failed. Triggering C2 and C1 rollback.\n", transactionId);
            throw new RuntimeException("DS2 failure: DistributedSystem2 is locked.");
        }

        System.out.printf("[%s] SUCCESS: DistributedSystem2 Updated and COMMITTED.\n", transactionId);
    }

    @Override
    public void compensate(String transactionId) throws Exception {
        System.out.printf("[%s] COMPENSATING: Executing C3 (DistributedSystem2 Rollback)...\n", transactionId);
        TimeUnit.MILLISECONDS.sleep(100);
        System.out.printf("[%s] COMPENSATION SUCCESS: C3 completed.\n", transactionId);
    }
}
