package com.example.publishsubscribemq.mqserver;

import com.example.publishsubscribemq.common.Request;
import com.example.publishsubscribemq.common.Response;
import com.example.publishsubscribemq.common.arguments.*;
import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.returns.BasicReturns;
import com.example.publishsubscribemq.common.returns.SubScribeReturns;
import com.example.publishsubscribemq.common.tools.BinaryTool;
import com.example.publishsubscribemq.common.tools.Consume;
import com.example.publishsubscribemq.mqserver.VirtualHost;
import com.example.publishsubscribemq.mqserver.core.BasicProperties;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

//服务器端程序
public class BrokerServer {
    //???
    private ServerSocket serverSocket = null;
    private VirtualHost virtualHost = new VirtualHost("default");
    //与当前服务器通信的其他客服端合集
    private Map<String, Socket> sessions = new HashMap<>();
    //引入一个线程池用来处理多个客户端的请求
    private ExecutorService executorService = null;
    //引入一个 boolean 类型的变量控制服务器是否继续运行
    //volatile：保证内存可见性，确保多个线程之间能同时感受到 runnable 变量的变化
    private volatile boolean runnable = true;

    public BrokerServer(int port) throws IOException {
        serverSocket = new ServerSocket(port);
    }

    //开启服务器的方法
    public void start() throws IOException {
        System.out.println("[brokerServer:start] 服务器，启动成功");
        //使用这个方法new出来的线程池，线程池中的线程数量在不足时可以自动创建
        executorService = Executors.newCachedThreadPool();
        try {
            while (runnable) {
                //服务器端接收客户端发来的socket（服务器端和客户端连接）
                //这里只是表示三次挥手连接上了
                //阻塞等待新连接
                Socket clientSocket = serverSocket.accept();
                executorService.submit(() -> {
                    //将后续处理客户端的请求扔进线程池
                    handleConnection(clientSocket);
                });
            }
        } catch (SocketException e) {
            System.out.println("[BrokerServer:start] 服务器正常关闭连接");
        }

    }

    //关闭服务器的方法
    public void stop() throws IOException {
        System.out.println("[brokerServer:stop] 服务器，关闭成功");
        //关闭服务器与客户端连接的通道
        //当执行这个方法时，立即打断 accept(),并且抛出 SocketException异常，是正常的异常现象，不是bug
        serverSocket.close();
        //暂停runnable
        runnable = false;
        //关闭线程池
        executorService.shutdown();

    }

    /**
     * 使用这个方法来处理一个客户端的连接
     *
     * @param clientSocket 客户端信息
     */
    private void handleConnection(Socket clientSocket) {
        //拿到客户端的流数据
        try (InputStream inputStream = clientSocket.getInputStream();
             OutputStream outputStream = clientSocket.getOutputStream()) {
            try (DataInputStream dataInputStream = new DataInputStream(inputStream);
                 DataOutputStream dataOutputStream = new DataOutputStream(outputStream)) {
                while (true) {
                    //读取请求并解析
                    Request request = readAndParse(dataInputStream);
                    //根据解析结果计算响应
                    Response response = computeResponse(request, clientSocket);
                    //返回响应结果给客户端
                    writeBackData(dataOutputStream, response);
                }

            } catch (EOFException | SocketException e) {
                //对于 EOFException 异常来说，是 data 输入流读取完了客户端发送来的数据请求抛出的异常
                //对于 SocketException 异常来说，可能是客户端结束了连接
                //上述这两个异常都是结束循环的正确异常
                System.out.println("[BrokerServer:handleConnection] 数据读取完毕");
            }
            //由于自定义
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
        } finally {
            //处理收尾工作
            try {
                //当连接处理完毕，关闭socket
                clientSocket.close();
                //一个TCP连接中可能包含多个 channel，需要把当前这个 socket 对应的所有 channel 也顺便清理掉
                clearCloseSession(clientSocket);
            } catch (IOException e) {
                e.printStackTrace();
            }
        }

    }

    /**
     * 清空当前与服务器相连接的所有 channel
     * 注意这里可能多个不同的channelId对应的是同一个socket对象
     * 针对同一个队列，一遍遍历一遍删除是大忌
     *
     * @param clientSocket 一个与 TCP 连接的客户端的信息
     */
    private void clearCloseSession(Socket clientSocket) {
        List<String> toDeleteIds = new ArrayList<>();
        for (Map.Entry<String, Socket> entry : sessions.entrySet()) {
            //如果满足条件将key存储起来
            if (entry.getValue() == clientSocket) toDeleteIds.add(entry.getKey());
        }
        //正式清除所有的无用的 channel
        for (String deleteKey : toDeleteIds) {
            sessions.remove(deleteKey);
        }
    }

    /**
     * type 和 length 虽然是 int 类型，但它们在网络上传输的时候就是 32 位的原始 0/1 数据（4 字节，大端序）。
     * DataInputStream.readInt() 只是把 4 字节还原成 int，不做语义转换。
     * body 更是纯字节块，不解释、不转码，后续怎么用由业务层决定：
     * 是 JSON？→ 再用 new String(body, StandardCharsets.UTF_8) 反序列化
     * 是 Protobuf？→ 再用 Protobuf.parseFrom(body)
     * 是文件？→ 直接 Files.write(path, body)
     * <p>
     * 小结：网络只认字节，DataInputStream 只负责“原样切片”。至于这些字节代表什么、怎么用，是上层业务的事，后面再转化。
     *
     * @param dataInputStream 支持 int读取 的输入流
     * @return 解析后的数据
     * @throws IOException
     */

    private Request readAndParse(DataInputStream dataInputStream) throws IOException {
        Request request = new Request();
        //这里使用dataInputStream.readInt()，readInt()已经将数据转化为 java 整数了
        request.setType(dataInputStream.readInt());
        //这里记录的就是二进制数据的长度
        request.setLength(dataInputStream.readInt());
        //这个里面每个字节存放的是由01组成的原始数据
        byte[] body = new byte[request.getLength()];
        int length = dataInputStream.read(body);
        if (length != request.getLength()) {
            throw new MqException("[BrokerServer:readAndParse] 数据读取失败！！");
        }
        request.setPayload(body);

        return request;
    }

    /**
     * 在解析数据之后，对数据进行处理，算出响应
     *
     * @param request      请求数据
     * @param clientSocket 在创建信道存储 session 会话时需要存储与服务器对应的这个客户端的信息
     * @return 响应结果返回
     */
    private Response computeResponse(Request request, Socket clientSocket) throws IOException, ClassNotFoundException {
        //反序列化先
        BasicArguments basicArguments = (BasicArguments) BinaryTool.messageDeserialization(request.getPayload());
        System.out.println("[BrokerServer:computeResponse] 拿到解析后的数据：basicArguments=" + basicArguments.toString());
        boolean ok = true;
        if (request.getType() == 0x1) {
            //0x1表示创建信道
            sessions.put(basicArguments.getChannelId(), clientSocket);
            System.out.println("[brokerServer:computeResponse] 信道创建成功");
        } else if (request.getType() == 0x2) {
            //0x2表示删除信道
            sessions.remove(basicArguments.getChannelId());
            System.out.println("[brokerServer:computeResponse] 信道销毁成功");
        } else if (request.getType() == 0x3) {
            //0x3表示创建交换机
            //向下转型--exchangeDeclareArguments中是创建交换机方法的参数
            ExchangeDeclareArguments params = (ExchangeDeclareArguments) basicArguments;
            ok = virtualHost.exchangeDeclare(params.getExchangeName(), params.getExchangeType(), params.isDurable(),
                    params.isAutoDelete(), params.getArguments());
        } else if (request.getType() == 0x4) {
            //0x4表示销毁交换机
            ExchangeDeleteArguments params = (ExchangeDeleteArguments) basicArguments;
            ok = virtualHost.exchangeDelete(params.getExchangeName());
        } else if (request.getType() == 0x5) {
            //0x5表示创建队列
            QueueDeclareArguments params = (QueueDeclareArguments) basicArguments;
            ok = virtualHost.queueDeclare(params.getQueueName(), params.isAutoDelete(), params.isDurable(),
                    params.isExclusive(), params.getArguments());
        } else if (request.getType() == 0x6) {
            //0x6表示销毁队列
            QueueDeleteArguments params = (QueueDeleteArguments) basicArguments;
            ok = virtualHost.queueDelete(params.getQueueName());
        } else if (request.getType() == 0x7) {
            //0x7创建绑定
            BindDeclareArguments params = (BindDeclareArguments) basicArguments;
            ok = virtualHost.bindDeclare(params.getExchangeName(), params.getQueueName(), params.getBindingKey());
        } else if (request.getType() == 0x8) {
            //0x8绑定销毁
            BindDeleteArguments params = (BindDeleteArguments) basicArguments;
            ok = virtualHost.bindDelete(params.getExchangeName(), params.getQueueName());
        } else if (request.getType() == 0x9) {
            //0x9发布消息
            BasicPublishArguments params = (BasicPublishArguments) basicArguments;
            ok = virtualHost.basicPublish(params.getExchangeName(), params.getRoutingKey(), params.getBasicProperties(), params.getBody());
        } else if (request.getType() == 0xa) {
            //0xa订阅消息
            BasicConsumerArguments params = (BasicConsumerArguments) basicArguments;
            ok = virtualHost.basicConsumer(params.getConsumerTag(), params.getQueueName(), params.isAutoAck(), new Consume() {
                //这里在服务器端，默认处理消息的 consume 是将需要被处理的数据返回至客户端，交由客户端直接处理
                @Override
                public void handlerConsume(String consumerTag, BasicProperties basicProperties, byte[] body) throws IOException {
                    //对于服务器来说，他的任务是将消息队列中已有的消息返回给客户端
                    //这种客户端和服务器交互的场景，数据想要返回给客户端是通过写回的方式
                    //通过 channelId 找到客户端
                    Socket clientSocket = sessions.get(consumerTag);
                    //当客户端方断开与服务器的连接时，此时.closed()返回值为true
                    if (clientSocket == null || clientSocket.isClosed()) {
                        throw new MqException("[brokerServer:computeResponse] 客户端连接已断开...");
                    }
                    //将要返回的消息进行打包，这个打包好的数据应该作为返回参数的payLoad
                    SubScribeReturns backData = new SubScribeReturns();
                    backData.setBody(body);
                    backData.setBasicProperties(basicProperties);
                    backData.setConsumerTag(consumerTag);
                    //服务器收到请求后就会返回给消费者，可能会多次返回，在后续得返回中是没有对应的响应的
                    backData.setRid("");
                    backData.setChannelId(consumerTag);
                    //将上述需要返回的内容打包为进行序列化
                    byte[] backMessage = BinaryTool.messageSerializable(backData);

                    Response response = new Response();
                    response.setType(0xc);
                    response.setLength(backMessage.length);
                    response.setPayload(backMessage);

                    //将数据写回
                    DataOutputStream dataOutputStream = new DataOutputStream(clientSocket.getOutputStream());
                    writeBackData(dataOutputStream, response);
                }
            });
        } else if (request.getType() == 0xb) {
            BasicAckArguments params = (BasicAckArguments) basicArguments;
            ok = virtualHost.basicAck(params.getQueueName(), params.getMessageId());
        } else {
            throw new MqException("[brokerServer:computeResponse] type未知！type=" + request.getType());
        }

        //构造返回对象
        BasicReturns basicReturns = new BasicReturns();
        basicReturns.setRid(basicArguments.getRid());
        basicReturns.setChannelId(basicArguments.getChannelId());
        basicReturns.setOk(true);
        byte[] backData = BinaryTool.messageSerializable(basicReturns);

        Response response = new Response();
        response.setType(request.getType());
        response.setLength(backData.length);
        response.setPayload(backData);
        return response;
    }

    private void writeBackData(DataOutputStream dataOutputStream, Response response) throws IOException {
        //这里进行数据的写回
        dataOutputStream.writeInt(response.getType());
        dataOutputStream.writeInt(response.getLength());
        dataOutputStream.write(response.getPayload());
        //注意这里要进行数据缓冲的刷新
        dataOutputStream.flush();

    }


}
