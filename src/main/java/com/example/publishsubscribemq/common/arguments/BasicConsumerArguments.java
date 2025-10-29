package com.example.publishsubscribemq.common.arguments;

import com.example.publishsubscribemq.mqserver.core.BasicProperties;

import java.io.Serializable;

public class BasicConsumerArguments extends BasicArguments implements Serializable {
    //发送到那个队列
    private String queueName;
    //是否为自动应答
    private boolean autoAck;
    //消费者身份标识
    private String consumerTag;

    public String getQueueName() {
        return queueName;
    }

    public void setQueueName(String queueName) {
        this.queueName = queueName;
    }

    public boolean isAutoAck() {
        return autoAck;
    }

    public void setAutoAck(boolean autoAck) {
        this.autoAck = autoAck;
    }

    public String getConsumerTag() {
        return consumerTag;
    }

    public void setConsumerTag(String consumerTag) {
        this.consumerTag = consumerTag;
    }
}
