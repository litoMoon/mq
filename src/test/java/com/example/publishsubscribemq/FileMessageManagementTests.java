package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.core.BasicProperties;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.Message;
import com.example.publishsubscribemq.mqserver.datacenter.FileMessageManagement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.util.LinkedList;

public class FileMessageManagementTests {
    FileMessageManagement fileMessageManagement=new FileMessageManagement();
    private Message message=new Message();
    private MSGQueue msgQueue=new MSGQueue();
    private final String testQueue1="testQueue1";
    private final String testQueue2="testQueue2";
    @BeforeEach
    public void setUp() throws IOException {
        //在每个测试之前先创立文件
       fileMessageManagement.createQueue(testQueue1);
       fileMessageManagement.createQueue(testQueue2);
    }
    @AfterEach
    public void tearDown(){
        //在每个测试之后销毁文件，避免这次的操作会干扰影响到下一次的操作
        fileMessageManagement.deleteQueue(testQueue1);
        fileMessageManagement.deleteQueue(testQueue2);
    }

    //消息测试--创建队列目录以及子文件
    @Test
    public void createQueueTest() throws IOException {
        fileMessageManagement.createQueue(testQueue1);
    }
    //删除队列目录以及子文件
    @Test
    public void deleteQueueTest(){
        fileMessageManagement.deleteQueue(testQueue1);
    }
    //检查目录和文件是否存在
    @Test
    public void checkFileExits(){
        //这里的判断可以使用断言来进行判断
        //fileMessageManagement.checkFileExits(testQueue1);
        //使用这个断言来判断是否存在
        Assertions.assertTrue(fileMessageManagement.checkFileExits(testQueue1));
        Assertions.assertTrue(fileMessageManagement.checkFileExits(testQueue2));
    }
    //创建队列
    public MSGQueue createMSGQueue(){
        MSGQueue queue=new MSGQueue();
        queue.setName(testQueue1);
        queue.setDurable(false);
        queue.setAutoDelete(false);
        queue.setExclusive(false);
        queue.setArguments("aaa",1);
        return queue;
    }
    //创建消息
    public Message createMessage(){
        Message message=new Message();
        message.setBasicProperties(new BasicProperties());
        message.setMessageId("");
        byte[] body=new byte[]{104, 101, 108, 108, 111};
        message.setBody(body);
        return message;
    }
    //测试 stat 读操作
    @Test
    public void readStatTest(){
        //从 stat 中读数据--使用spring提供的反射的机制
        FileMessageManagement.Stat stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",testQueue1);
        Assertions.assertEquals(0,stat.totalCount);
        Assertions.assertEquals(0,stat.validCount);
    }

    //测试 stat 写操作
    @Test
    public void writeStatTest(){
        FileMessageManagement.Stat stat=new FileMessageManagement.Stat();
        stat.validCount=1;
        stat.totalCount=5;
        ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"writeStat",msgQueue.getName(),stat);
        stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",msgQueue.getName());
        Assertions.assertEquals(1,stat.validCount);
        Assertions.assertEquals(5,stat.totalCount);
    }

    //生产者生产消息测试
    @Test
    public void sendMessage() throws IOException {
        message=createMessage();
        msgQueue=createMSGQueue();
//        System.out.println(message.getIsValid());
        fileMessageManagement.sendMessage(msgQueue,message);
        FileMessageManagement.Stat stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",msgQueue.getName());
        Assertions.assertTrue(fileMessageManagement.checkFileExits(msgQueue.getName()));
//        Assertions.assertEquals(1,stat.validCount);
//        Assertions.assertEquals(1,stat.totalCount);
    }

    //消费者消费消息
    @Test
    public void consumeMessage() throws IOException, ClassNotFoundException {
        //发送消息到队列
        fileMessageManagement.sendMessage(createMSGQueue(),message);
        FileMessageManagement.Stat stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",msgQueue.getName());
        Assertions.assertEquals(2,stat.validCount);
        Assertions.assertEquals(2,stat.totalCount);
        //从队列中取出消息消费
        fileMessageManagement.consumeMessage(msgQueue,message);
        stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",msgQueue.getName());
        Assertions.assertEquals(1,stat.validCount);
        Assertions.assertEquals(2,stat.totalCount);
    }

    //获取到队列中所有的数据
    @Test
    public void getAllMessageFromQueueTest() throws IOException, ClassNotFoundException {
        sendMessage();
        fileMessageManagement.getAllMessageFromQueue(testQueue1);
        LinkedList<Message> allMessagesFromQueue = fileMessageManagement.getAllMessageFromQueue(testQueue1);
        Assertions.assertEquals(1,allMessagesFromQueue.size());
    }

    //gc测试
    @Test
    public void GCTest() throws IOException, ClassNotFoundException, InterruptedException {
        msgQueue=createMSGQueue();
        //这里总的五条有效的一条
        writeStatTest();
        //发送一条消息到队列
        sendMessage();
        fileMessageManagement.GC(msgQueue);
       FileMessageManagement.Stat stat=ReflectionTestUtils.
                invokeMethod(fileMessageManagement,"readStat",msgQueue.getName());
        Assertions.assertEquals(1,stat.validCount);
        Assertions.assertEquals(1,stat.totalCount);
    }

}
