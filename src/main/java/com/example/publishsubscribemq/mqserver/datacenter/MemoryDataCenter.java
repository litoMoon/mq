package com.example.publishsubscribemq.mqserver.datacenter;

import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Exchange;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.Message;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

//操作内存
public class MemoryDataCenter {
    //交换机
    //第一个参数是交换机的名字第二个参数是交换机
    private ConcurrentHashMap<String, Exchange> exchangeMap = new ConcurrentHashMap<>();
    //绑定
    //第一个参数是交换机的名字，第二个是队列名和确定的交换机
    private ConcurrentHashMap<String, ConcurrentHashMap<String, Binding>> bindingMaps = new ConcurrentHashMap<>();
    //队列
    //第一个是队列名，第二个参数是队列
    private ConcurrentHashMap<String, MSGQueue> queueMap = new ConcurrentHashMap<>();
    //消息
    //参数一：消息UUID，参数二：消息
    private ConcurrentHashMap<String, Message> messageMap = new ConcurrentHashMap<>();
    //队列中的所有消息
    //参数一：队列名 参数二：消息链表
    private ConcurrentHashMap<String, LinkedList<Message>> queueMessageMap = new ConcurrentHashMap<>();
    //待确定的消息
    //参数一：队列名 参数二：由消息UUID和消息体
    private ConcurrentHashMap<String, ConcurrentHashMap<String, Message>> waitAckMessageMap = new ConcurrentHashMap<>();

    //新增交换机
    public void addExchange(Exchange exchange) {
        exchangeMap.put(exchange.getName(), exchange);
        System.out.println("[MemoryDataCenter:addExchange] 交换机添加成功");
    }

    //删除交换机
    public void deleteExchange(String exchangeName) {
        exchangeMap.remove(exchangeName);
        System.out.println("[MemoryDataCenter:deleteExchange] 交换机删除成功");
    }

    //查询交换机
    public Exchange getExchange(String exchangeName) {
        return exchangeMap.get(exchangeName);
    }

    //新增队列
    public void addMSQueue(MSGQueue msgQueue) {
        queueMap.put(msgQueue.getName(), msgQueue);
        System.out.println("[MemoryDataCenter:addMSQueue] 队列添加成功");
    }

    //删除队列
    public void deleteMSGQueue(String msgQueueName) {
        queueMap.remove(msgQueueName);
        System.out.println("[MemoryDataCenter:deleteMSGQueue] 队列删除成功");
    }

    //查询队列
    public MSGQueue getMSGQueue(String msgQueueName) {
        return queueMap.get(msgQueueName);
    }

    //新增消息
    public void addMessage(Message message) {
        messageMap.put(message.getMessageId(), message);
        System.out.println("[MemoryDataCenter:addMessage] 消息添加成功");
    }

    //删除消息
    public void deleteMessage(String messageId) {
        messageMap.remove(messageId);
        System.out.println("[MemoryDataCenter:deleteMessage] 消息删除成功");
    }

    //查询消息
    public Message getMessage(String messageId) {
        return messageMap.get(messageId);
    }

    //新增绑定
    public void addBinding(Binding binding) {
        //应该先获取交换机对应的有关队列的绑定hash
        //computeIfAbsent表示有则返回，无则创建一个新的并且赋值给bindingMap
        ConcurrentHashMap<String, Binding> bindingMap = bindingMaps.computeIfAbsent(binding.getExchangeName(),
                k -> new ConcurrentHashMap<>());
        //单条都是线程安全的，但是条与条之间可能会出现线程安全问题
        synchronized (bindingMap) {
            if (bindingMap.get(binding.getQueueName()) != null) {
                throw new MqException("绑定信息已经存在");
            }
            bindingMap.put(binding.getQueueName(), binding);
        }

    }

    //删除绑定
    public void deleteBinding(Binding binding) {
        ConcurrentHashMap<String, Binding> bindingMap = bindingMaps.get(binding.getExchangeName());
        if (bindingMap == null) return;
        synchronized (bindingMap) {
            if (bindingMap.get(binding.getQueueName()) == null) {
                throw new MqException("绑定信息不存在");
            }
            bindingMap.remove(binding.getQueueName());
        }

    }

    //查询绑定
    //查询单条绑定消息
    //查询整个绑定消息
    public Binding getBinding(String exchangeName, String queueName) {
        ConcurrentHashMap<String, Binding> bindingMap = bindingMaps.get(exchangeName);
        if (bindingMap == null) return null;

        synchronized (bindingMap) {
            //这里如果绑定存在就返回绑定了，如果不存在肯定返回的就是null
            return bindingMap.get(queueName);
        }

    }

    public ConcurrentHashMap<String, Binding> getAllBinding(String exchangeName) {
        return bindingMaps.get(exchangeName);
    }


    //新增队列消息中的消息
    public void addMessageToQueue(MSGQueue queue, Message message) {
        LinkedList<Message> messages = queueMessageMap.computeIfAbsent(queue.getName(), k -> new LinkedList<>());
        synchronized (messages) {
            messages.add(message);
        }
        //这里新增的数据表示是生产者才生产的消息，将消息放入执行队列之后，应该也要在消息队列中新增消息
        addMessage(message);

    }

    //获取消息队列中的消息
    public Message pollMSGQueueMessage(MSGQueue queue) {
        LinkedList<Message> messages = queueMessageMap.get(queue.getName());
        if (messages == null) {
            throw new MqException("消息队列不存在");
        }
        synchronized (messages) {
            if (messages.size() == 0) {
                throw new MqException("队列为空队列");
            }
            return messages.remove(0);
        }

    }

    //查询消息队列中的消息
    public Message getMSGQueueMessage(MSGQueue queue) {
        LinkedList<Message> messages = queueMessageMap.get(queue.getName());
        if (messages == null) {
            throw new MqException("消息队列不存在");
        }
        synchronized (messages) {
            if (messages.size() == 0) {
                throw new MqException("队列为空队列");
            }
            return messages.get(0);
        }

    }

    //获取指定队列中的消息个数
    public int getMSGQueueMessageSize(MSGQueue queue) {
        //注意这里的返回值为 null
        LinkedList<Message> messages = queueMessageMap.get(queue.getName());
        //这里需要进行判空处理防止出现空指针异常
        if (messages == null) return 0;
        synchronized (messages) {
            return messages.size();
        }

    }


    //新增不确定消息
    public void addWaitAckMessage(MSGQueue queue, Message message) {
        ConcurrentHashMap<String, Message> waitAckMessages = waitAckMessageMap.computeIfAbsent(queue.getName(), k -> new ConcurrentHashMap<>());
        waitAckMessages.put(message.getMessageId(), message);
    }

    //确定消息
    public void confirmMessage(MSGQueue queue, Message message) {
        ConcurrentHashMap<String, Message> waitAckMessages = waitAckMessageMap.get(queue.getName());
        if (waitAckMessages == null) return;
        synchronized (waitAckMessages) {
            if (waitAckMessages.size() == 0) {
                throw new MqException("待确认消息队列为空队列");
            }
            waitAckMessages.remove(message.getMessageId());
        }

    }

    //查询不确定消息
    public Message getWaitMessage(MSGQueue queue, Message message) {
        ConcurrentHashMap<String, Message> waitAckMessages = waitAckMessageMap.get(queue.getName());
        if (waitAckMessages == null) return null;
        synchronized (waitAckMessages) {
            if (waitAckMessages.size() == 0) {
                throw new MqException("待确认消息队列为空队列");
            }
            return waitAckMessages.get(message.getBasicProperties().getMessageId());
        }
    }

    //查询所有不确定消息
    public ConcurrentHashMap<String, Message> getAllWaitMessage(MSGQueue queue) {
        return waitAckMessageMap.get(queue.getName());
    }

    //将硬盘上的数据持久化数据恢复到内存中
    public void recovery(DiskDataCenter diskData) throws IOException, ClassNotFoundException {
        //在恢复之前先清空一下缓存
        exchangeMap.clear();
        queueMap.clear();
        bindingMaps.clear();
        messageMap.clear();
        queueMessageMap.clear();

        DiskDataCenter diskDataCenter = diskData;
        //交换机消息恢复
        List<Exchange> exchanges = diskDataCenter.selectAllInfoFromExchange();
        for (Exchange exchange : exchanges) {
            exchangeMap.put(exchange.getName(), exchange);
        }
        //队列消息恢复
        List<MSGQueue> queues = diskDataCenter.selectAllInfoFromMSGQueue();
        for (MSGQueue msgQueue : queues) {
            queueMap.put(msgQueue.getName(), msgQueue);
        }
        //绑定消息恢复
        List<Binding> bindings = diskDataCenter.selectAllInfoFromBinding();
        for (Binding binding : bindings) {
            String exchangeName = binding.getExchangeName();
            ConcurrentHashMap<String, Binding> bindingMap = bindingMaps.computeIfAbsent(exchangeName, k -> new ConcurrentHashMap<>());
            bindingMap.put(binding.getQueueName(), binding);
        }
        //消息信息恢复
        for (MSGQueue queue : queues) {
            LinkedList<Message> allMessageFromQueue = diskDataCenter.getAllMessageFromQueue(queue.getName());
            queueMessageMap.put(queue.getName(), allMessageFromQueue);
            for (Message message : allMessageFromQueue) {
                messageMap.put(message.getMessageId(), message);
            }
        }
        //注意这里之所以未写未确定消息是因为未确定消息的产生来自于，消费者从消息队列中获取了数据但是未应答消息，
        //这里恢复内存数据将所有的消息都恢复了，消费者重新从数据中获取消息，才会新增未应答消息，一旦在等待ack过程中
        //服务器重启了，“未确认消息”就变成了“未被取走的消息”
    }


}
