package com.example.publishsubscribemq.common.returns;

import com.example.publishsubscribemq.mqserver.core.BasicProperties;

import java.io.Serializable;

public class SubScribeReturns extends BasicReturns implements Serializable {
    //唯一身份标识
    private String consumerTag;
    private BasicProperties basicProperties;
    private byte[] body;

    public String getConsumerTag() {
        return consumerTag;
    }

    public void setConsumerTag(String consumerTag) {
        this.consumerTag = consumerTag;
    }

    public BasicProperties getBasicProperties() {
        return basicProperties;
    }

    public void setBasicProperties(BasicProperties basicProperties) {
        this.basicProperties = basicProperties;
    }

    public byte[] getBody() {
        return body;
    }

    public void setBody(byte[] body) {
        this.body = body;
    }
}
