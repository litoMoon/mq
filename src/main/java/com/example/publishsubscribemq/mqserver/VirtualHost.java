package com.example.publishsubscribemq.mqserver;

import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqserver.core.*;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import com.example.publishsubscribemq.mqserver.core.ConsumerManager;
import com.example.publishsubscribemq.mqserver.datacenter.DiskDataCenter;
import com.example.publishsubscribemq.mqserver.datacenter.MemoryDataCenter;

import java.io.IOException;
import java.util.Map;

//将对内存和硬盘的操作整合
public class VirtualHost {
    private String virtualHostName;
    //当操作内存的对象一创建出来时，那些存储再内存的对象就已经存在了
    private MemoryDataCenter memoryDataCenter = new MemoryDataCenter();
    private DiskDataCenter diskDataCenter = new DiskDataCenter();
    private Router router = new Router();
    private Object exchangeLocker = new Exchange();
    private Object queueLocker = new Exchange();
    //这里的this表示将当前的virtualHost实例对象传过去
    private ConsumerManager consumerManager = new ConsumerManager(this);

    public MemoryDataCenter getMemoryDataCenter() {
        return memoryDataCenter;
    }

    public DiskDataCenter getDiskDataCenter() {
        return diskDataCenter;
    }

    public VirtualHost(String virtualHostName) {
        this.virtualHostName = virtualHostName;
        //针对数据库文件进行建库建表操作
        diskDataCenter.init();
        //恢复硬盘的数据去到内存
        try {
            memoryDataCenter.recovery(diskDataCenter);
            //在进行数据恢复时由于之前底层的逻辑代码会有异常的出现，在这里对数据异常进行统一的处理
            //不在向上抛出，在代码的业务逻辑编写阶段一定会需要有一个 part 针对代码出现的问题统一进行处理
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        }
    }

    //添加交换机
    public boolean exchangeDeclare(String exchangeName, ExchangeType exchangeType,
                                   boolean durable, boolean autoDelete, Map<String, Object> arguments) {
        //使用交换机名＋交换机原始名字 重命名的方法，利于各个虚拟机之间的隔离
        exchangeName = virtualHostName + exchangeName;
        try {
            synchronized (exchangeLocker) {
                //先查询该交换机是否存在
                //查询操作要求快肯定还是从内存查询，硬盘是为了方便持久化的存储
                Exchange curExchange = memoryDataCenter.getExchange(exchangeName);
                if (curExchange != null) {
                    System.out.println("[VirtualHost:exchangeDeclare] 交换机已经存在,exchangeName=" + exchangeName);
                    return true;
                }
                //创建交换机实例
                Exchange exchange = new Exchange();
                exchange.setName(exchangeName);
                exchange.setType(exchangeType);
                exchange.setAutoDelete(autoDelete);
                exchange.setDurable(durable);
                exchange.setArguments(arguments);
                //先新增交换机到硬盘上
                //相较于内存来说，在硬盘上新增交换机更可能会出错，
                //先增硬盘中的数据，避免先增内存但是硬盘出错，还需要回滚内存数据
                if (durable) diskDataCenter.insertInfoToExchange(exchange);
                //增加数据内容到内存
                memoryDataCenter.addExchange(exchange);
                System.out.println("[VirtualHost:exchangeDeclare] 新增交换机成功,exchangeName=" + exchangeName);
                return true;
            }
        } catch (Exception e) {
            System.out.println("[VirtualHost:exchangeDeclare] 新增交换机失败,exchangeName=" + exchangeName);
            e.printStackTrace();//打印错误的堆栈信息
            return false;
        }

    }
    //删除交换机

    /**
     * 删除交换机
     *
     * @param exchangeName 交换机名称
     * @return 成功-true 失败-false
     */
    public boolean exchangeDelete(String exchangeName) {
        //重新赋值名字
        exchangeName = virtualHostName + exchangeName;
        try {
            synchronized (exchangeLocker) {
                Exchange curExchange = memoryDataCenter.getExchange(exchangeName);
                if (curExchange == null) {
                    throw new MqException("交换机信息不存在");
                }
                //删除硬盘上的数据
                if (curExchange.getDurable()) {
                    diskDataCenter.deleteInfoFromExchange(exchangeName);
                }
                //删除内存上的数据
                memoryDataCenter.deleteExchange(exchangeName);
                System.out.println("[VirtualHost:exchangeDelete] 删除交换机成功,exchangeName=" + exchangeName);
            }
            return true;
        } catch (Exception e) {
            System.out.println("[VirtualHost:exchangeDelete] 删除交换机失败,exchangeName=" + exchangeName);
            e.printStackTrace();
            return false;
        }
    }


    /**
     * 新增队列
     *
     * @param queueName  队列名称
     * @param autoDelete 是否自动删除队列
     * @param durable    是否持久化
     * @param exclusive  是否独占
     * @param arguments  其余参数设置
     * @return 成功-true，失败-false
     */
    public boolean queueDeclare(String queueName, boolean autoDelete,
                                boolean durable, boolean exclusive, Map<String, Object> arguments) {
        queueName = virtualHostName + queueName;
        try {
            synchronized (queueLocker) {
                MSGQueue curMSGQueue = memoryDataCenter.getMSGQueue(queueName);
                if (curMSGQueue != null) {
                    System.out.println("[VirtualHost:queueDeclare] 队列已经存在,queueName=" + queueName);
                    return true;
                }
                MSGQueue queue = new MSGQueue();
                queue.setName(queueName);
                queue.setDurable(durable);
                queue.setAutoDelete(autoDelete);
                queue.setExclusive(exclusive);
                queue.setArguments(arguments);
                //判断是否持久化＋存储
                if (durable) {
                    diskDataCenter.insertInfoToMSGQueue(queue);
                }
                //内存存储
                memoryDataCenter.addMSQueue(queue);
                System.out.println("[VirtualHost:queueDeclare] 新增队列成功,queueName=" + queueName);
                return true;
            }
        } catch (Exception e) {
            System.out.println("[virtualHost:queueDeclare] 新增队列失败,queueName=" + queueName);
            e.printStackTrace();
            return false;
        }

    }


    /**
     * 删除队列信息
     *
     * @param queueName 队列名称
     * @return 成功-true 失败-false
     */
    public boolean queueDelete(String queueName) {
        //重新赋值名字
        queueName = virtualHostName + queueName;
        try {
            synchronized (queueLocker) {
                MSGQueue curQueue = memoryDataCenter.getMSGQueue(queueName);
                if (curQueue == null) {
                    throw new MqException("队列信息不存在");
                }
                //删除硬盘上的数据
                if (curQueue.getDurable()) {
                    diskDataCenter.deleteInfoFromQueue(queueName);
                }
                //删除内存上的数据
                memoryDataCenter.deleteMSGQueue(queueName);
                System.out.println("[virtualHost:queueDelete] 删除队列成功,queueName=" + queueName);
                return true;
            }
        } catch (Exception e) {
            System.out.println("[virtualHost:queueDelete] 删除队列失败,queueName=" + queueName);
            e.printStackTrace();
            return false;
        }
    }

    /**
     * 添加绑定信息
     *
     * @param exchangeName 交换机名
     * @param queueName    队列名
     * @param bindingKey   绑定key
     * @return 成功-true 失败-false
     */
    public boolean bindDeclare(String exchangeName, String queueName, String bindingKey) {
        //重新赋名字
        exchangeName = virtualHostName + exchangeName;
        queueName = virtualHostName + queueName;
        //创建绑定
        try {
            synchronized (exchangeLocker) {
                synchronized (queueLocker) {
                    //查询交换机、队列、绑定是否存在
                    Exchange curExchange = memoryDataCenter.getExchange(exchangeName);
                    MSGQueue curMSGQueue = memoryDataCenter.getMSGQueue(queueName);
                    if (curExchange == null || curMSGQueue == null) {
                        throw new MqException("交换机信息或队列信息不存在");
                    }
                    if (!router.checkBindingKey(bindingKey)) {
                        throw new MqException("bindingKey 数据错误");
                    }
                    Binding binding = new Binding();
                    binding.setBindingKey(bindingKey);
                    binding.setQueueName(queueName);
                    binding.setExchangeName(exchangeName);
                    Binding curBinding = memoryDataCenter.getBinding(exchangeName, queueName);
                    if (curBinding != null) {
                        System.out.println("[virtualHost:bindDeclare] 绑定信息已经存在,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
                        throw new MqException("绑定信息不存在");
                    }
                    if (curExchange.getDurable() && curMSGQueue.getDurable()) {
                        //在硬盘存储数据
                        diskDataCenter.insertInfoToBinding(binding);
                    }
                    memoryDataCenter.addBinding(binding);
                    System.out.println("[virtualHost:bindDeclare] 添加绑定成功,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
                    return true;
                }
            }
        } catch (Exception e) {
            System.out.println("[virtualHost:bindDeclare] 添加绑定失败,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
            e.printStackTrace();
            return false;
        }
    }

    public boolean bindDelete(String exchangeName, String queueName) {
        exchangeName = virtualHostName + exchangeName;
        queueName = virtualHostName + queueName;
        try {
            synchronized (exchangeLocker) {
                synchronized (queueLocker) {
                    //判断绑定是否存在
                    Binding curBinding = memoryDataCenter.getBinding(exchangeName, queueName);
                    if (curBinding == null) {
                        System.out.println("[virtualHost:bindDelete] 绑定信息已经存在,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
                        throw new MqException("绑定信息不存在");
                    }
                    //删除硬盘的数据
                    diskDataCenter.deleteInfoFromBinding(curBinding);
                    //删除内存的数据
                    diskDataCenter.deleteInfoFromBinding(curBinding);
                    System.out.println("[virtualHost:bindDelete] 绑定删除成功,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
                    return true;
                }
            }
        } catch (Exception e) {
            System.out.println("[virtualHost:bindDelete] 绑定删除失败,exchangeName=" + exchangeName + "," + "queueName=" + queueName);
            e.printStackTrace();
            return false;
        }
    }

    /**
     * 注意这里的消息发送成功返回true并不代码消息确确实实经过routingKey和bindingKey的比对放入消息队列中
     * 而是代表消息发送到交换机成功了，如若没有匹配成功上，消息会被丢弃
     * <p>
     * <p>
     * topic得路由逻辑是, 如果路径失败 则 该队列不会接受消息所有得队列都匹配失败,消息直接丢弃
     * 和basicpublish 返回true没关系
     * basicPublish 返回true  只是表示 消息成功投递到交换机,而不是成功匹配到队列里面了
     * 只要交换机 接收到消息.那么就是返回true ,而不管队列是否匹配了
     * <p>
     * 这个方法其实就是判定交换机存在不，交换机对应的队列有不，对应的 routingKey 和 bindingKey能对应得上不
     * 如果对应上了就开始了sendMessage
     *
     * @param exchangeName    发送到那个交换机
     * @param basicProperties 消息属性
     * @param body            消息正文
     * @param routingKey      与后面选择队列有关
     * @return 成功-true 失败-false
     */
    public boolean basicPublish(String exchangeName, String routingKey, BasicProperties basicProperties, byte[] body) {
        exchangeName = virtualHostName + exchangeName;
        //判断一下交换机是否存在
        try {
            Exchange exchange = memoryDataCenter.getExchange(exchangeName);
            if (exchange == null) throw new MqException("交换机信息不存在");
            //校验routingKey是否合法
            if (!router.checkRoutingKey(routingKey))
                throw new MqException("RoutingKey 数据错误");
            if (exchange.getType() == ExchangeType.DIRECT) {
                //如果为直接交换机类型，那么 routingKey 中存储的就直接是队列名
                String queueName = virtualHostName + routingKey;
                //查看队列是否存在
                MSGQueue queue = memoryDataCenter.getMSGQueue(queueName);
                if (queue == null) {
                    throw new MqException("队列信息不存在");
                }
                //创建消息
                Message message = new Message().createMessage(routingKey, basicProperties, body);
                //将消息发送到对应的队列中
                sendMessage(queue, message);
            } else {
                //当程序执行到这里时代表交换机类型不是直接交换机
                //获取交换机绑定的所有队列的信息
                for (Map.Entry<String, Binding> bindingsMap :
                        memoryDataCenter.getAllBinding(exchangeName).entrySet()) {
                    //拿到单个绑定的实例--前面为 key，后面为 value
                    Binding binding = bindingsMap.getValue();
                    //拿到 queue ＋判断 queue 是否存在
                    MSGQueue queue = memoryDataCenter.getMSGQueue(binding.getQueueName());
                    if (queue == null) {
                        System.out.println("[virtualHost:basicPublish] 当前队列消息不存在");
                        continue;
                    }
                    //这里是看 routingKey 和 bindingKey 能否对应上，如果对应不上，就出错了这里
                    if (!router.checkExchangeType(exchange.getType(), routingKey, binding)) {
                        continue;
                    }
                    //创建消息
                    Message message = new Message().createMessage(routingKey, basicProperties, body);
                    //将消息发送到对应的队列中
                    sendMessage(queue, message);
                }
            }
            return true;
        } catch (MqException e) {
            System.out.println(e.getMessage());
            e.printStackTrace();
            return false;
        }
    }

    private void sendMessage(MSGQueue queue, Message message) {
        //先判断消息是否持久化
        try {
            if (message.getDeliverMode() == 2) {
                diskDataCenter.sendMessage(queue, message);
            }
            memoryDataCenter.addMessageToQueue(queue, message);
            //将队列消息放入blockingQueue中
            consumerManager.notifyConsumer(queue);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * @param consumerTag 类似订阅者的唯一身份标识
     * @param queueName   队列名
     * @param autoACK     是否为自动应答
     * @param consume     如何消费，会执行什么样的流程
     * @return 成功-true，失败false
     */
    //添加订阅者信息
    public boolean basicConsumer(String consumerTag, String queueName, boolean autoACK, Consume consume) {
        queueName = virtualHostName + queueName;
        //新增订阅者
        MSGQueue queue = memoryDataCenter.getMSGQueue(queueName);
        if (queue == null) {
            throw new MqException("队列信息不存在");
        }
        consumerManager.addConsumer(consumerTag, queueName, autoACK, consume);
        return false;
    }

    //应答--走到这里表示执行完毕可以进行数据信息的删除了
    public boolean basicAck(String queueName, String messageId) {
        try {
            MSGQueue queue = memoryDataCenter.getMSGQueue(queueName);
            if (queue == null) {
                throw new MqException("队列信息不存在");
            }
            Message message = memoryDataCenter.getMessage(messageId);
            if (message == null) {
                throw new MqException("交换机信息不存在");
            }
            //删除硬盘上的数据
            if (message.getDeliverMode() == 2) {
                diskDataCenter.consumeMessage(queue, message);
            }
            //删除待确认消息的数据
            memoryDataCenter.confirmMessage(queue, message);
            //删除内存上的数据
            memoryDataCenter.deleteMessage(messageId);
            System.out.println("[VirtualHost:basicAck] 消息消费成功！queueName=" + queueName + ",messageId=" + messageId);
            return true;
        } catch (Exception e) {
            e.printStackTrace();
            System.out.println("[VirtualHost:basicAck] 消息消费失败！queueName=" + queueName + ",messageId=" + messageId);
            return false;
        }
    }

}
