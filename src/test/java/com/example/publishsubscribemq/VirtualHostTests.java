package com.example.publishsubscribemq;

import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqserver.VirtualHost;
import com.example.publishsubscribemq.mqserver.core.BasicProperties;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import org.apache.tomcat.util.http.fileupload.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;

import java.io.File;
import java.io.IOException;
import java.util.UUID;

@SpringBootTest
public class VirtualHostTests {
    //在测试用例中每次都需要准备测试工作和收尾工作
    private VirtualHost virtualHost=null;
    @BeforeEach
    public void setUp(){
        PublishSubscribeMqApplication.context= SpringApplication.run(PublishSubscribeMqApplication.class);
        virtualHost=new VirtualHost("default");
    }
    @AfterEach
    public void tearDown() throws IOException {
        PublishSubscribeMqApplication.context.close();
         //删除数据库表的信息
         //virtualHost.getDiskDataCenter().deleteDB();
        //删除硬盘的目录--使用这个方法时不用确保为空目录，标准库提供的方法要求为空目录
        File dataDir=new File("./data");
        FileUtils.deleteDirectory(dataDir);

        virtualHost=null;
    }
    @Test
    public void exchangeDeclare(){
       boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
    }
    @Test
    public void exchangeDelete(){
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        ok=virtualHost.exchangeDelete("testExchange");
        Assertions.assertTrue(ok);
    }
    @Test
    public void queueDeclare(){
        boolean ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);
    }
    @Test
    public void queueDelete(){
        boolean ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);
        ok=virtualHost.queueDelete("testQueue");
        Assertions.assertTrue(ok);
    }
    @Test
    public void bindDeclare(){
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
         ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);
         ok=virtualHost.bindDeclare("testExchange","testQueue","testBindingKey");
         Assertions.assertTrue(ok);
    }
    @Test
    public void bindDelete(){
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);
        ok=virtualHost.bindDeclare("testExchange","testQueue","testBindingKey");
        Assertions.assertTrue(ok);
        ok=virtualHost.bindDelete("testExchange","testQueue");
        Assertions.assertTrue(ok);
    }

    @Test
    public void basicPublish(){
        //发送消息到交换机
        //消息内容的初始化
        BasicProperties basicProperties=new BasicProperties();
        basicProperties.setDeliverMode(2);
        basicProperties.setRoutingKey("testQueue");
        basicProperties.setMessageId(UUID.randomUUID().toString());
        byte[] body=new byte[]{};

        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);
        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","");
        Assertions.assertTrue(ok);

        //在这里得时候消息已经放进了，扫描线程就会开始工作
        ok=virtualHost.basicPublish("testExchange","testQueue",basicProperties,"hello".getBytes());
        Assertions.assertTrue(ok);

    }

    //直接交换机
    //先订阅队列，后发送消息
    @Test
    public void basicConsumer1() throws InterruptedException {
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("testQueue",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

        Thread.sleep(500);

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","testQueue",null,"hello".getBytes());
    }
    //先发送消息,后订阅队列
    @Test
    public void basicConsumer2() throws InterruptedException {
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","testQueue",null,"hello".getBytes());

        Thread.sleep(500);

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("testQueue",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

    }
    //扇出交换机
    //先订阅队列，后发送消息
    @Test
    public void basicConsumer3() throws InterruptedException {
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.FANOUT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","testBindingKey");

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","testQueue",null,"hello".getBytes());

        Thread.sleep(500);

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("testQueue",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

    }
    //先发送消息，后订阅队列
    @Test
    public void basicConsumer4() throws InterruptedException{
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.FANOUT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","testBindingKey");

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("testQueue",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

        Thread.sleep(500);

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","testQueue",null,"hello".getBytes());
    }

    //主题交换机
    //先订阅队列，后发送消息
    @Test
    public void basicConsumer5() throws InterruptedException {
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.TOPIC,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","aaa.bbb.#");
//        ok=virtualHost.bindDeclare("testExchange","testQueue2","aaa.bbb.#");

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","aaa.bbb.ccc",null,"hello".getBytes());

        Thread.sleep(500);

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("aaa.bbb.ccc",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

    }
    //先发送消息，后订阅队列
    @Test
    public void basicConsumer6() throws InterruptedException{
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.FANOUT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","aaa.bbb.#");

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("aaa.bbb.ccc",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
            }
        });

        Thread.sleep(500);

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","aaa.bbb.ccc",null,"hello".getBytes());
    }

    @Test
    public void basicConsumer7() throws InterruptedException{
        //交换机得有
        boolean ok= virtualHost.exchangeDeclare("testExchange", ExchangeType.FANOUT,
                true,false,null);
        Assertions.assertTrue(ok);
        //队列得有
        ok=virtualHost.queueDeclare("testQueue",false,true,false,null);
        Assertions.assertTrue(ok);

        //绑定得有
        ok=virtualHost.bindDeclare("testExchange","testQueue","aaa.bbb.#");

        //订阅队列
        virtualHost.basicConsumer("testConsumerTag", "testQueue", false, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) {
                System.out.println("消息Id：messageId="+basicProperties.getMessageId());
                System.out.println("消息正文：messageBody="+new String(body,0,body.length));
                Assertions.assertEquals("aaa.bbb.ccc",basicProperties.getRoutingKey());
                Assertions.assertArrayEquals("hello".getBytes(),body);
                Assertions.assertEquals(1,basicProperties.getDeliverMode());
                virtualHost.basicAck("testQueue",basicProperties.getMessageId());
            }
        });

        Thread.sleep(500);

        //发送消息
        //此时还没有创建消息， basicProperties 和 body 都还是散装的，在basicPublish方法中会创建完整的消息
        virtualHost.basicPublish("testExchange","aaa.bbb.ccc",null,"hello".getBytes());
    }


}
