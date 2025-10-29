package com.example.publishsubscribemq.mqserver.core;

import com.example.publishsubscribemq.common.tools.Consume;

//记录消费者客户端的信息
public class ConsumerEnv {
    private String consumerTag;
    private String queueName;
    private boolean autoACK;
    private Consume consume;

    public ConsumerEnv(String consumerTag, String queueName, boolean autoACK, Consume consume) {
        this.consumerTag = consumerTag;
        this.queueName = queueName;
        this.autoACK = autoACK;
        this.consume = consume;
    }

    public String getConsumerTag() {
        return consumerTag;
    }

    public void setConsumerTag(String consumerTag) {
        this.consumerTag = consumerTag;
    }

    public String getQueueName() {
        return queueName;
    }

    public void setQueueName(String queueName) {
        this.queueName = queueName;
    }

    public boolean isAutoACK() {
        return autoACK;
    }

    public void setAutoACK(boolean autoACK) {
        this.autoACK = autoACK;
    }

    public Consume getConsume() {
        return consume;
    }

    public void setConsume(Consume consume) {
        this.consume = consume;
    }
}
