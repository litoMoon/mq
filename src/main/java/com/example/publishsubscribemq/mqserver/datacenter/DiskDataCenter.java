package com.example.publishsubscribemq.mqserver.datacenter;

import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Exchange;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.Message;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;

/**
 * 该类用于统一硬盘操作
 */
public class DiskDataCenter {
    FileMessageManagement fileMessageManagement = new FileMessageManagement();
    DataManagement dataManagement = new DataManagement();

    public void init() {
        //进行前期初始化工作
        dataManagement.init();//数据库
        fileMessageManagement.init();//磁盘
    }

    /**
     * 创建队列目录以及子文件
     *
     * @param queueName 队列名
     */
    public void createQueue(String queueName) throws IOException {
        fileMessageManagement.createQueue(queueName);
    }

    /**
     * 删除队列目录以及子文件
     *
     * @param queueName
     */
    public void deleteInfoFromQueue(String queueName) {
        fileMessageManagement.deleteQueue(queueName);
    }

    /**
     * 获取指定目录下所有的消息数据
     *
     * @param queueName 指定消息队列名
     * @return 获取的消息数据
     * @throws IOException
     * @throws ClassNotFoundException
     */
    public LinkedList<Message> getAllMessageFromQueue(String queueName) throws IOException, ClassNotFoundException {
        return fileMessageManagement.getAllMessageFromQueue(queueName);
    }

    /**
     * 生产者生产消息并发送到指定目录
     *
     * @param queue   指定队列
     * @param message 生产者生产的消息
     */
    public void sendMessage(MSGQueue queue, Message message) throws IOException {
        fileMessageManagement.sendMessage(queue, message);
    }

    /**
     * 消费者消费消息，注意当消费者消费消息后，需要判断此时是否需要进行gc操作
     *
     * @param queue   被消费的队列名
     * @param message 被消费的消息
     * @throws IOException
     * @throws ClassNotFoundException
     */
    public void consumeMessage(MSGQueue queue, Message message) throws IOException, ClassNotFoundException, InterruptedException {
        fileMessageManagement.consumeMessage(queue, message);
        if (fileMessageManagement.checkGC(queue.getName())) {
            //满足gc条件
            fileMessageManagement.GC(queue);
        }
    }

    /**
     * 检查指定队列下的数据是否存在--data.txt和 stat.txt
     *
     * @param queueName 被检查队列名
     * @return
     */
    public boolean checkFileExits(String queueName) {
        return fileMessageManagement.checkFileExits(queueName);
    }

    /**
     * 删除数据库＋表
     */
    public void deleteDB() {
        dataManagement.deleteDB();
    }

    /**
     * 插入数据进交换机
     *
     * @param exchange 交换机信息
     */
    public void insertInfoToExchange(Exchange exchange) {
        dataManagement.insertInfoToExchange(exchange);
    }

    /**
     * 查询所有交换机的信息
     *
     * @return 查询到的所有交换机的信息
     */
    public List<Exchange> selectAllInfoFromExchange() {
        return dataManagement.selectAllInfoFromExchange();
    }

    /**
     * 删除交换机信息
     *
     * @param name 交换机名称
     */
    public void deleteInfoFromExchange(String name) {
        dataManagement.deleteInfoFromExchange(name);
    }

    /**
     * 新增消息队列信息
     *
     * @param queue 新增的消息队列
     */
    public void insertInfoToMSGQueue(MSGQueue queue) throws IOException {
        dataManagement.insertInfoToMSGQueue(queue);
        //向数据库表中新增消息的同时，不仅仅是把队列对象写到数据库中，还需要创建对应的目录和文件
        fileMessageManagement.createQueue(queue.getName());
    }

    /**
     * 查询所有消息队列的信息
     *
     * @return 查询到的所有消息队列的信息
     */
    public List<MSGQueue> selectAllInfoFromMSGQueue() {
        return dataManagement.selectAllInfoFromMSGQueue();
    }

    /**
     * 删除消息队列的信息
     *
     * @param name 绑定队列的唯一
     */
    public void deleteInfoFromMSGQueue(String name) {
        dataManagement.deleteInfoFromMSGQueue(name);
        //删除数据库表中消息的同时，不仅仅是把队列对象要删除数据库中，还需要删除对应的目录和文件
        fileMessageManagement.deleteQueue(name);
    }

    /**
     * 新增绑定消息
     *
     * @param binding 绑定消息
     */
    public void insertInfoToBinding(Binding binding) {
        dataManagement.insertInfoToBinding(binding);
    }

    /**
     * 查询所有绑定信息
     *
     * @return 查询到的所有的绑定信息
     */
    public List<Binding> selectAllInfoFromBinding() {
        return dataManagement.selectAllInfoFromBinding();
    }

    /**
     * 删除指定的绑定信息
     *
     * @param binding 将要被删除的绑定信息
     */
    public void deleteInfoFromBinding(Binding binding) {
        dataManagement.deleteInfoFromBinding(binding);
    }


}
