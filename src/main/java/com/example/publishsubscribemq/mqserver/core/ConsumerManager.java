package com.example.publishsubscribemq.mqserver.core;

import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqserver.VirtualHost;
import com.example.publishsubscribemq.mqserver.core.ConsumerEnv;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.Message;

import java.util.concurrent.*;

public class ConsumerManager {
    //VirtualHost类中有可以操作内存数据的对象
    private VirtualHost parent = null;
    //线程池--初始有4个线程在线程池中
    private ExecutorService workPool = Executors.newFixedThreadPool(4);
    //扫描线程
    private Thread scannerThread = null;
    //阻塞队列
    private BlockingDeque<String> tokenQueue = new LinkedBlockingDeque<>();

    public ConsumerManager(VirtualHost parent) {
        this.parent = parent;
        //扫描线程时刻等待-扫描着，消息一入队列就会立刻扫描
        scannerThread = new Thread(() -> {
            //这里表示扫描队列会需要一直不停的查看阻塞队列中是否有消息存在
            while (true) {
                try {
                    //当消息发送到队列以后，就会将队列的名称放入tokenQueue中，放入tokenQueue中意味着通知消费者来消费消息
                    //拿到令牌--从blockingQueue中获取到已入消息的队列信息
                    String queueName = tokenQueue.take();
                    //根据令牌，找到队列
                    MSGQueue queue = parent.getMemoryDataCenter().getMSGQueue(queueName);
                    if (queue == null) {
                        //抛出异常
                        throw new MqException("队列信息不存在");
                    }
                    synchronized (queue) {
                        consumeMessage(queue);
                    }

                } catch (MqException | InterruptedException e) {
                    e.printStackTrace();
                }
            }
        });
        //设置为后台线程
        scannerThread.setDaemon(true);
        //启动线程
        scannerThread.start();
    }

    public void addConsumer(String consumerTag, String queueName, boolean autoACK, Consume consume) {

        MSGQueue queue = parent.getMemoryDataCenter().getMSGQueue(queueName);
        if (queue == null) {
            throw new MqException("队列信息不存在");
        }
        //构造订阅者对象
        ConsumerEnv consumerEnv = new ConsumerEnv(consumerTag, queueName, autoACK, consume);
        synchronized (queue) {
            queue.addConsumer(consumerEnv);
            //此处需要处理意外情况：消费者之前还未入队列但队列中已经有消息了
            int messageCount = parent.getMemoryDataCenter().getMSGQueueMessageSize(queue);
            for (int i = 0; i < messageCount; i++) {
                consumeMessage(queue);
            }

        }

    }

    private void consumeMessage(MSGQueue queue) {
        //按照轮询的方式找出消费者
        ConsumerEnv consumeEnv = queue.getConsumeEnv();
        if (consumeEnv == null) {
            //走到这里表示此时还没有消费者存在，返回直到有消费者消费消息为止
            return;
        }
        //从消息队列中获取消息
        Message message = parent.getMemoryDataCenter().getMSGQueueMessage(queue);
        if (message == null) {
            //走到这里表示消费者有了，但是消息还没有，返回，直到有消息了在消费
            return;
        }

        //这个submit表示当前这个线程需要执行的操作
        workPool.submit(() -> {
            try {
                //在执行回调函数之前先将消息放入待确定消息中
                parent.getMemoryDataCenter().addWaitAckMessage(queue, message);
                //执行回调函数，注意这里需要注意如若回调函数执行失败如抛异常
                consumeEnv.getConsume().handlerConsume(consumeEnv.getConsumerTag(), message.getBasicProperties(), message.getBody());
                //执行到这里说明回调函数已经正确执行完毕了，执行自动应答
                //如若不是自动应答为手动应答的话需要调用basicAck方法
                if (consumeEnv.isAutoACK()) {
                    //删除硬盘上的数据
                    if (message.getDeliverMode() == 2) {
                        parent.getDiskDataCenter().consumeMessage(queue, message);
                    }
                    //删除待确认消息
                    parent.getMemoryDataCenter().confirmMessage(queue, message);
                    //删除内存上的数据
                    parent.getMemoryDataCenter().deleteMessage(message.getMessageId());
                    System.out.println("[ConsumerManage:consumeMessage] 消息被成功消费！ queueName=" + queue.getName());
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        });
    }

    public void notifyConsumer(MSGQueue queue) {
        tokenQueue.add(queue.getName());
    }
}
