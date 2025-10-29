package com.example.publishsubscribemq.mqclient;

import com.example.publishsubscribemq.common.Request;
import com.example.publishsubscribemq.common.arguments.*;
import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.returns.BasicReturns;
import com.example.publishsubscribemq.common.tools.BinaryTool;
import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqserver.core.BasicProperties;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 要知道一个信道给服务器发送的请求可能不止一条，信道接收到服务器的响应先后顺序也不一定是按照发送顺序的，
 * 此时有一个rid，表示请求id，当收到服务器的响应时可以根据请求id找到服务器当前回应的那个请求，所以说
 * 这个时候需要在每个信道对象中有个map来记录当前信道收到的所有的响应，响应中包含rid又可以区分出是那个请求
 */
public class Channel {
    //身份标识
    private String channelId;

    //回调方法
    private Consume consume = null;

    //当前 channel 属于那个连接下的
    private Connection connection = null;

    //存储接收来自服务器发送的消息
    //服务器是主动推送到达队列的消息给 channel，这里需要有个变量来接收一下
    private ConcurrentHashMap<String, BasicReturns> backMap = new ConcurrentHashMap<>();

    public Channel(String channelId, Connection connection) {
        this.channelId = channelId;
        this.connection = connection;
    }

    //生成请求 Rid
    public String getNewRid() {
        return "R-" + UUID.randomUUID();
    }

    //创建channel
    public boolean createChannel() throws IOException {
        BasicArguments arguments = new BasicArguments();
        arguments.setChannelId(channelId);
        arguments.setRid(getNewRid());
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        //构造请求
        Request request = new Request();
        request.setType(0x1);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        //写数据到服务器
        connection.sendRequest(request);
        //等待响应
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //关闭当前channel
    public boolean close() throws IOException {
        BasicArguments arguments = new BasicArguments();
        arguments.setRid(getNewRid());
        arguments.setChannelId(channelId);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x2);
//        System.out.println(request.getLength());
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //创建交换机
    public boolean exchangeDeclare(String exchangeName, ExchangeType exchangeType,
                                   boolean durable, boolean autoDelete, Map<String, Object> arguments) throws IOException {
        ExchangeDeclareArguments declareArguments = new ExchangeDeclareArguments();
        declareArguments.setChannelId(channelId);
        declareArguments.setRid(getNewRid());
        declareArguments.setAutoDelete(autoDelete);
        declareArguments.setDurable(durable);
        declareArguments.setArguments(arguments);
        declareArguments.setExchangeName(exchangeName);
        declareArguments.setExchangeType(exchangeType);
        byte[] payLoad = BinaryTool.messageSerializable(declareArguments);

        Request request = new Request();
        request.setType(0x3);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(declareArguments.getRid());
        return basicReturns.isOk();
    }

    //删除交换机
    public boolean deleteExchange(String exchangeName) throws IOException {
        ExchangeDeleteArguments arguments = new ExchangeDeleteArguments();
        arguments.setChannelId(channelId);
        arguments.setRid(getNewRid());
        arguments.setExchangeName(exchangeName);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x4);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //创建队列
    public boolean queueDeclare(String queueName, boolean autoDelete, boolean exclusive,
                                boolean durable, Map<String, Object> arguments) throws IOException {
        QueueDeclareArguments declareArguments = new QueueDeclareArguments();
        declareArguments.setChannelId(channelId);
        declareArguments.setRid(getNewRid());
        declareArguments.setArguments(arguments);
        declareArguments.setQueueName(queueName);
        declareArguments.setAutoDelete(autoDelete);
        declareArguments.setDurable(durable);
        declareArguments.setExclusive(exclusive);
        byte[] payLoad = BinaryTool.messageSerializable(declareArguments);

        Request request = new Request();
        request.setType(0x5);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(declareArguments.getRid());
        return basicReturns.isOk();
    }

    //销毁队列
    public boolean queueDelete(String queueName) throws IOException {
        QueueDeleteArguments arguments = new QueueDeleteArguments();
        arguments.setQueueName(queueName);
        arguments.setChannelId(channelId);
        arguments.setRid(getNewRid());
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x6);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //创建绑定
    public boolean bindDeclare(String exchangeName, String queueName, String bindingKey) throws IOException {
        BindDeclareArguments arguments = new BindDeclareArguments();
        arguments.setRid(getNewRid());
        arguments.setChannelId(channelId);
        arguments.setQueueName(queueName);
        arguments.setExchangeName(exchangeName);
        arguments.setBindingKey(bindingKey);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x7);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //解除绑定
    public boolean bindDelete(String exchangeName, String queueName) throws IOException {
        BindDeleteArguments arguments = new BindDeleteArguments();
        arguments.setRid(getNewRid());
        arguments.setChannelId(channelId);
        arguments.setQueueName(queueName);
        arguments.setExchangeName(exchangeName);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x8);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //发布消息
    public boolean basicPublish(String exchangeName, String routingKey,
                                BasicProperties basicProperties, byte[] body) throws IOException {
        BasicPublishArguments arguments = new BasicPublishArguments();
        arguments.setRid(getNewRid());
        arguments.setChannelId(channelId);
        arguments.setBasicProperties(basicProperties);
        arguments.setBody(body);
        arguments.setExchangeName(exchangeName);
        arguments.setRoutingKey(routingKey);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0x9);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //订阅队列
    public boolean basicConsumer(String queueName, boolean autoAck, Consume consume) throws IOException {
        if (this.consume != null) {
            throw new MqException("[Channel:basicConsume] 已经设置过消费信息的回调了，不能重复设置！！");
        }
        this.consume = consume;
        BasicConsumerArguments arguments = new BasicConsumerArguments();
        arguments.setConsumerTag(channelId);
        arguments.setChannelId(channelId);
        arguments.setRid(getNewRid());
        arguments.setAutoAck(autoAck);
        arguments.setQueueName(queueName);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0xa);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //Ack应答
    public boolean basicAck(String queueName, String messageId) throws IOException {
        BasicAckArguments arguments = new BasicAckArguments();
        arguments.setChannelId(channelId);
        arguments.setRid(getNewRid());
        arguments.setQueueName(queueName);
        arguments.setMessageId(messageId);
        byte[] payLoad = BinaryTool.messageSerializable(arguments);

        Request request = new Request();
        request.setType(0xb);
        request.setLength(payLoad.length);
        request.setPayload(payLoad);

        connection.sendRequest(request);
        BasicReturns basicReturns = waitReturns(arguments.getRid());
        return basicReturns.isOk();
    }

    //等待返回
    private BasicReturns waitReturns(String rid) {
        BasicReturns basicReturns = null;
        while ((basicReturns = backMap.get(rid)) == null) {
            //当前没有对应该请求的响应--阻塞等待
            synchronized (this) {
                try {
                    wait();
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        }
        backMap.remove(rid);
        return basicReturns;
    }

    //唤醒所有的等待
    public void notifyWait(BasicReturns basicReturns) {
        //先将收到的数据信息放入channel的接收map中
        //因为在等待的方法中会有不断尝试获取basicReturns返回值是否存在
        backMap.put(basicReturns.getRid(), basicReturns);
        synchronized (this) {
            //唤醒所有的等待线程
            notifyAll();
        }

    }

    public String getChannelId() {
        return channelId;
    }

    public void setChannelId(String channelId) {
        this.channelId = channelId;
    }

    public Consume getConsume() {
        return consume;
    }

    public void setConsume(Consume consume) {
        this.consume = consume;
    }

    public Connection getConnection() {
        return connection;
    }

    public void setConnection(Connection connection) {
        this.connection = connection;
    }

    public ConcurrentHashMap<String, BasicReturns> getBackMap() {
        return backMap;
    }

    public void setBackMap(ConcurrentHashMap<String, BasicReturns> backMap) {
        this.backMap = backMap;
    }
}
