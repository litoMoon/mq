package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.core.*;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import com.example.publishsubscribemq.mqserver.datacenter.DiskDataCenter;
import com.example.publishsubscribemq.mqserver.datacenter.MemoryDataCenter;
import org.apache.tomcat.util.http.fileupload.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

@SpringBootTest
public class MemoryDataCenterTests {
    MemoryDataCenter memoryDataCenter=null;
    @BeforeEach
    public void setUp(){
        memoryDataCenter=new MemoryDataCenter();
    }
    @AfterEach
    public void tearDown(){
        memoryDataCenter=null;
    }

    private Exchange createTestExchange(String exchangeName){
        Exchange exchange=new Exchange();
        exchange.setName(exchangeName);
        exchange.setType(ExchangeType.FANOUT);
        exchange.setDurable(false);
        exchange.setAutoDelete(false);
        return exchange;
    }
    private MSGQueue createTestQueue(String queueName){
        MSGQueue queue=new MSGQueue();
        queue.setName(queueName);
        queue.setDurable(false);
        queue.setExclusive(false);
        queue.setAutoDelete(false);
        return queue;
    }
    private Message createTestMessage(){
        Message message=new Message();
        BasicProperties basicProperties=new BasicProperties();
        message.setBasicProperties(basicProperties);
        message.setMessageId("");//会自动生成UUID
        return message;
    }
    //针对交换机进行测试
    @Test
    public void exchangeTest(){
        //先构造一个交换机＋插入
        Exchange expectExchange=createTestExchange("测试交换机");
        memoryDataCenter.addExchange(expectExchange);
        //查询交换机
        Exchange actualExchange=memoryDataCenter.getExchange("测试交换机");
        Assertions.assertEquals(expectExchange,actualExchange);
        //删除交换机
        memoryDataCenter.deleteExchange("测试交换机");
       //再次进行查询
        actualExchange= memoryDataCenter.getExchange("测试交换机");
        Assertions.assertNull(actualExchange);
    }

    //针对队列进行测试
    @Test
    public void queueTest(){
        MSGQueue expectMSGQueue=createTestQueue("测试队列");
        memoryDataCenter.addMSQueue(expectMSGQueue);
        MSGQueue actualQueue = memoryDataCenter.getMSGQueue("测试队列");
        Assertions.assertEquals(expectMSGQueue,actualQueue);
        memoryDataCenter.deleteMSGQueue("测试队列");
        actualQueue=memoryDataCenter.getMSGQueue("测试队列");
        Assertions.assertNull(actualQueue);
    }
    //针对绑定进行测试
    @Test
    public void bindingTest(){
        Binding expectBinding=new Binding();
        expectBinding.setBindingKey("testBindingKey");
        expectBinding.setExchangeName("testExchange");
        expectBinding.setQueueName("testQueue");
        //添加绑定
        memoryDataCenter.addBinding(expectBinding);
        //查询绑定信息
        Binding actualBinding = memoryDataCenter.getBinding("testExchange", "testQueue");
        //判定绑定信息
        Assertions.assertEquals(expectBinding,actualBinding);
        //删除绑定信息
        memoryDataCenter.deleteBinding(expectBinding);
        //再次查询绑定信息
        actualBinding=memoryDataCenter.getBinding("testExchange", "testQueue");
        Assertions.assertNull(actualBinding);

    }

    //针对消息进行测试
    @Test
    public void messageTest(){
        Message expectMessage=createTestMessage();
        memoryDataCenter.addMessage(expectMessage);
        Message actualMessage=memoryDataCenter.getMessage(expectMessage.getMessageId());
        Assertions.assertEquals(expectMessage,actualMessage);
        memoryDataCenter.deleteMessage(expectMessage.getMessageId());
        actualMessage=memoryDataCenter.getMessage(expectMessage.getMessageId());
        Assertions.assertNull(actualMessage);
    }

    //针对队列消息进行测试
    @Test
    public void queueMessageTest(){
        MSGQueue expectQueue=createTestQueue("testQueue");
        List<Message> expectMessage=new ArrayList<>();
        for (int i = 1; i <=10; i++) {
            Message message=createTestMessage();
            expectMessage.add(message);
            memoryDataCenter.addMessageToQueue(expectQueue,message);
        }
        List<Message> actualMessage=new ArrayList<>();
        for(int i=1;i<=10;i++){
            Message message = memoryDataCenter.pollMSGQueueMessage(expectQueue);
            actualMessage.add(message);
        }
        Assertions.assertEquals(expectMessage.size(),actualMessage.size());
        for (int i=0;i<expectMessage.size();i++){
            Assertions.assertEquals(expectMessage.get(i), actualMessage.get(i));
        }
    }

    //针对队列中未确认消息进行测试
    @Test
    public void queueMessageWaitACK(){
        Message expectMessage=createTestMessage();
        MSGQueue expectMsgQueue=createTestQueue("testQueue");
        memoryDataCenter.addWaitAckMessage(expectMsgQueue,expectMessage);
        ConcurrentHashMap<String, Message> actualWaitMessages = memoryDataCenter
                .getAllWaitMessage(expectMsgQueue);
        Assertions.assertEquals(1,actualWaitMessages.size());
        memoryDataCenter.confirmMessage(expectMsgQueue,expectMessage);
        actualWaitMessages = memoryDataCenter
                .getAllWaitMessage(expectMsgQueue);
        Assertions.assertEquals(0,actualWaitMessages.size());
    }

    //恢复消息数据进行测试
    //在进行数据恢复前，得先有数据再数据库和消息文件中
    //当测试完毕之后应该要清空手动创建的测试数据
    @Test
    public void recoveryTest() throws IOException, ClassNotFoundException {
        //由于需要操作数据库，需要使用到mybatis
        PublishSubscribeMqApplication.context= SpringApplication.run(PublishSubscribeMqApplication.class);
        DiskDataCenter diskDataCenter=new DiskDataCenter();
        //在向数据库表中插入数据时，前提得先有库有表吧
        diskDataCenter.init();
       //交换机
        Exchange exceptExchange=createTestExchange("testExchange");
        diskDataCenter.insertInfoToExchange(exceptExchange);
       //队列
        MSGQueue exceptQueue=createTestQueue("testMSGQueue");
        diskDataCenter.insertInfoToMSGQueue(exceptQueue);
       //绑定关系
        Binding exceptBinding=new Binding();
        exceptBinding.setExchangeName("testExchange");
        exceptBinding.setQueueName("testMSGQueue");
        exceptBinding.setBindingKey("testBindingKey");
        diskDataCenter.insertInfoToBinding(exceptBinding);
       //消息
        Message exceptMessage=createTestMessage();
        diskDataCenter.sendMessage(exceptQueue,exceptMessage);//将消息信息写入到文件中

        //执行恢复操作
        memoryDataCenter.recovery(diskDataCenter);

        Exchange actualExchange= memoryDataCenter.getExchange(exceptExchange.getName());
        Assertions.assertEquals(actualExchange.getName(),exceptExchange.getName());
        MSGQueue actualMSGQueue= memoryDataCenter.getMSGQueue(exceptQueue.getName());
        Assertions.assertEquals(actualMSGQueue.getAutoDelete(),exceptQueue.getAutoDelete());
        Binding actualBinding=memoryDataCenter.getBinding("testExchange","testMSGQueue");
        Assertions.assertEquals(actualBinding.getBindingKey(),exceptBinding.getBindingKey());
        Message actualMessage=memoryDataCenter.getMSGQueueMessage(exceptQueue);
        Assertions.assertEquals(actualMessage.getMessageId(),exceptMessage.getMessageId());

        //执行完后需要删除测试数据，直接清空data目录，使用FileUtils类下的固定方法
        PublishSubscribeMqApplication.context.close();
        File file=new File("./data");
        FileUtils.deleteDirectory(file);
    }


}
