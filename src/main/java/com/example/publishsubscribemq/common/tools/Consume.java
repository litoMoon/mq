package com.example.publishsubscribemq.common.tools;

import com.example.publishsubscribemq.mqserver.core.BasicProperties;

import java.io.IOException;

public interface Consume {
    //这是一个函数式接口--表示具体要执行的回调函数
    void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException;
}
