package com.example.publishsubscribemq.mqserver.core.enums;

import lombok.Getter;

@Getter
public enum ExchangeType {
    DIRECT(0),
    FANOUT(1),
    TOPIC(2);

    private final int type;

    ExchangeType(int type) {
        this.type = type;
    }

}
