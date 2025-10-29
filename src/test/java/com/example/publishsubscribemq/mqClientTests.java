package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.BrokerServer;
import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqclient.Channel;
import com.example.publishsubscribemq.mqclient.Connection;
import com.example.publishsubscribemq.mqclient.ConnectionFactory;
import com.example.publishsubscribemq.mqserver.core.BasicProperties;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import org.apache.tomcat.util.http.fileupload.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;

import java.io.File;
import java.io.IOException;

public class mqClientTests {
    //服务器端
    private BrokerServer brokerServer=null;
    private ConnectionFactory factory=null;
    Thread t=null;
    //单元测试前准备工作
    @BeforeEach
    public void setUp() throws IOException {
        //有对数据库的操作(Mapper)，需要开启spring服务器
        PublishSubscribeMqApplication.context= SpringApplication.run(PublishSubscribeMqApplication.class);
        brokerServer=new BrokerServer(9090);
        factory=new ConnectionFactory();
        //启动服务器
        //这里进入start方法之后会进入死循环，单独开启一个线程来执行该方法
        t=new Thread(()->{
            try {
                brokerServer.start();
            } catch (IOException e) {
                e.printStackTrace();
            }
        });
        //开启线程
        t.start();

        //设置 ip地址 和端口号
        //这里设置的端口号和ip地址，后续在创建连接的时候会作为参数传递
        factory.setHost("127.0.0.1");
        factory.setPort(9090);

    }
    //测试连接
    @Test
    public void testConnection() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
    }
    //测试创建channel
    @Test
    public void testChannel() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
    }
    //交换机测试
    @Test
    public void exchangeTest() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        boolean ok=channel.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        ok=channel.deleteExchange("testExchange");
        Assertions.assertTrue(ok);
    }
    //队列测试
    @Test
    public void queueTest() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        boolean ok=channel.queueDeclare("testQueue",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.queueDelete("testQueue");
        Assertions.assertTrue(ok);
    }
    //绑定测试
    @Test
    public void bindTest() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        boolean ok=channel.queueDeclare("testQueue",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        ok=channel.bindDeclare("testExchange","testQueue","testBindingKey");
        Assertions.assertTrue(ok);

        ok = channel.bindDelete("testExchange", "testQueue");
        Assertions.assertTrue(ok);
    }
    //发送消息
    @Test
    public void basicPublishTest() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        boolean ok=channel.queueDeclare("testQueue",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        ok= channel.basicPublish("testExchange","testQueue",null,
                "hello".getBytes());
        Assertions.assertTrue(ok);

    }
    //订阅消息（直接交换机）
    @Test
    public void basicConsumerTest1() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        //创建队列
        boolean ok=channel.queueDeclare("testQueue",false,false,
                true,null);
        Assertions.assertTrue(ok);
        //创建交换机
        ok=channel.exchangeDeclare("testExchange", ExchangeType.DIRECT,
                true,false,null);
        Assertions.assertTrue(ok);
        //绑定队列和交换机
        ok=channel.bindDeclare("testExchange","testQueue","testBindingKey");
        Assertions.assertTrue(ok);
        //先发送消息到当前队列
        byte[] requestBody="hello".getBytes();
        ok=channel.basicPublish("testExchange","testQueue",null,requestBody);
        Assertions.assertTrue(ok);
        //订阅当前队列
        ok=channel.basicConsumer("testQueue", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException {
                System.out.println("接收到消息，消费者ID为："+consumerTag);
                Assertions.assertArrayEquals(requestBody,body);
                System.out.println("接收到消息，消息ID为："+basicProperties.getMessageId());
            }
        });
        Assertions.assertTrue(ok);
    }
    //订阅消息（扇出交换机）
    @Test
    public void basicConsumerTest2() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        //创建队列
        boolean ok=channel.queueDeclare("testQueue1",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.queueDeclare("testQueue2",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.queueDeclare("testQueue3",false,false,
                true,null);
        Assertions.assertTrue(ok);
        //创建交换机
        ok=channel.exchangeDeclare("testExchange", ExchangeType.FANOUT,
                true,false,null);
        Assertions.assertTrue(ok);
        //绑定队列和交换机
        ok=channel.bindDeclare("testExchange","testQueue1","testBindingKey");
        Assertions.assertTrue(ok);
        ok=channel.bindDeclare("testExchange","testQueue2","testBindingKey");
        Assertions.assertTrue(ok);
        ok=channel.bindDeclare("testExchange","testQueue3","testBindingKey");
        Assertions.assertTrue(ok);
        //先发送消息到当前队列
        byte[] requestBody="hello".getBytes();
        ok=channel.basicPublish("testExchange","",null,requestBody);
        Assertions.assertTrue(ok);
        //订阅当前队列
        ok=channel.basicConsumer("testQueue1", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException {
                System.out.println("接收到消息，消费者ID为："+consumerTag);
                Assertions.assertArrayEquals(requestBody,body);
                System.out.println("接收到消息，消息ID为："+basicProperties.getMessageId());
            }
        });

        Assertions.assertTrue(ok);
    }
    //订阅消息（主题交换机）
    @Test
    public void basicConsumerTest3() throws IOException {
        Connection connection=factory.newConnection();
        Assertions.assertNotNull(connection);
        Channel channel = connection.createChannel();
        Assertions.assertNotNull(channel);
        //创建队列
        boolean ok=channel.queueDeclare("testQueue1",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.queueDeclare("testQueue2",false,false,
                true,null);
        Assertions.assertTrue(ok);
        ok=channel.queueDeclare("testQueue3",false,false,
                true,null);
        Assertions.assertTrue(ok);
        //创建交换机
        ok=channel.exchangeDeclare("testExchange", ExchangeType.TOPIC,
                true,false,null);
        Assertions.assertTrue(ok);
        //绑定队列和交换机
        ok=channel.bindDeclare("testExchange","testQueue1","aaa.*.ccc");
        Assertions.assertTrue(ok);
        ok=channel.bindDeclare("testExchange","testQueue2","aaa.ddd");
        Assertions.assertTrue(ok);
        ok=channel.bindDeclare("testExchange","testQueue3","bbb.ccc.#");
        Assertions.assertTrue(ok);
        //先发送消息到当前队列
        byte[] requestBody="hello".getBytes();
        ok=channel.basicPublish("testExchange","bbb.ccc",null,requestBody);
        Assertions.assertTrue(ok);
        //订阅当前队列
        ok=channel.basicConsumer("testQueue3", true, new Consume() {
            @Override
            public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException {
                System.out.println("接收到消息，消费者ID为："+consumerTag);
                Assertions.assertArrayEquals(requestBody,body);
                System.out.println("接收到消息，消息ID为："+basicProperties.getMessageId());
            }
        });

        Assertions.assertTrue(ok);
    }
    //每个单元测试的收尾工作
    @AfterEach
    public void tearDown() throws IOException {
        //服务器端关闭连接
        //服务器一旦开启就会不停的while循环尝试去接收客服端发来的请求
        //客户端也会不断的循环尝试接收服务端的响应
        brokerServer.stop();
        //关闭spring的服务器
        PublishSubscribeMqApplication.context.close();
        //删除单元测试会建立的文件--直接强制删除整个目录
        File file=new File("./data");
        FileUtils.deleteDirectory(file);

        factory=null;

    }
}
