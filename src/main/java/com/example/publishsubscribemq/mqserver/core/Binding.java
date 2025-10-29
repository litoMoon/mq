package com.example.publishsubscribemq.mqserver.core;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class Binding {
    //交换机唯一表示
    private String exchangeName;
    //队列唯一表示
    private String queueName;

    private String bindingKey;

}
