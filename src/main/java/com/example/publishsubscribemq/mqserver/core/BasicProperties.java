package com.example.publishsubscribemq.mqserver.core;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class BasicProperties implements Serializable {
    //消息ID--唯一标识
    private String messageId;
    //与 bindingKey 对应
    private String routingKey;
    //是否持久化 2-持久化 1-不持久化,rabbitMq默认是不持久化的
    private int deliverMode = 1;
}
