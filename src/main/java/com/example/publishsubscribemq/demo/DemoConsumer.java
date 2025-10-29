package com.example.publishsubscribemq.demo;

import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqclient.Channel;
import com.example.publishsubscribemq.mqclient.Connection;
import com.example.publishsubscribemq.mqclient.ConnectionFactory;
import com.example.publishsubscribemq.mqserver.core.BasicProperties;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;

import java.io.IOException;

/**
 * 这个类表示一个消费者，
 * 通常这个一个单独的服务器程序
 */
public class DemoConsumer {
    public static void main(String[] args) throws IOException, InterruptedException {
        System.out.println("启动消费者！");
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("127.0.0.1");
        factory.setPort(9090);

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        //创建交换机和队列
        channel.exchangeDeclare("testExchange", ExchangeType.DIRECT, true, false, null);
        channel.queueDeclare("testQueue", true, false, false, null);

        channel.basicConsumer("testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException {
                System.out.println("[消费数据] 开始!");
                System.out.println("consumerTag = " + consumerTag);
                System.out.println("basicProperties = " + basicProperties);
                String bodyString = new String(body, 0, body.length);
                System.out.println("body=" + bodyString);
                System.out.println("[消费数据] 结束！");
            }
        });

        //由于消费者也不知道生产者要生产多少，就在这里通过这个循环模拟一直等待消费。
        while (true) {
            Thread.sleep(500);
        }

    }
}
