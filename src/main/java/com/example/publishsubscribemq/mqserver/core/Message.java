package com.example.publishsubscribemq.mqserver.core;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.UUID;

@Getter
@Setter
public class Message implements Serializable { //继承 Serializable 是为了实现序列化
    //消息属性
    private BasicProperties basicProperties = new BasicProperties();
    //消息正文
    private byte[] body;

    //工厂模式--创建 message 对象
    public Message createMessage(String routingKey,
                                 BasicProperties basicProperties,
                                 byte[] body) {
        Message message = new Message();
        if (basicProperties != null) message.setBasicProperties(basicProperties);
        message.setRoutingKey(routingKey);
        message.setMessageId("M-" + UUID.randomUUID());
        message.setBody(body);
        //deliveryMode默认是有值的，就不需要传递后面修改就行
        return message;
    }

    //设置存储偏移量，这两个变量设置的是当前文件在硬盘中的存储位置
    private transient long offsetBeg;
    private transient long offsetEnd;
    private byte isValid = 0x1; //0x1表示有效，0x0表示无效--实现逻辑删除

    public String getMessageId() {
        return basicProperties.getMessageId();
    }

    public void setMessageId(String MessageId) {
        basicProperties.setMessageId(MessageId);
    }

    public int getDeliverMode() {
        return this.basicProperties.getDeliverMode();
    }

    public void setDeliverMode(int mode) {
        basicProperties.setDeliverMode(mode);
    }

    public String getRoutingKey() {
        return basicProperties.getRoutingKey();
    }

    public void setRoutingKey(String routingKey) {
        basicProperties.setRoutingKey(routingKey);
    }
}
