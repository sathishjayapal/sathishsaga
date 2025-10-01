package me.sathish.sagas;

public interface SathishSagaInterface {
    String getName();
    void execute(String transactionId) throws Exception;
    void compensate(String transactionId) throws Exception;
}
