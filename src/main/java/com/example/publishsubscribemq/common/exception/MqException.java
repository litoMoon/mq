package com.example.publishsubscribemq.common.exception;

public class MqException extends RuntimeException {
    private String reason;

    public MqException(String reason) {
        super(reason);
        this.reason = reason;
    }
}
