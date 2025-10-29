package com.example.publishsubscribemq.mqclient;

import com.example.publishsubscribemq.common.Request;
import com.example.publishsubscribemq.common.Response;
import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.returns.BasicReturns;
import com.example.publishsubscribemq.common.returns.SubScribeReturns;
import com.example.publishsubscribemq.common.tools.BinaryTool;

import java.io.*;
import java.net.Socket;
import java.net.SocketException;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

//表示连接上了之后可以进行的一系列操作
public class Connection {

    private Socket socket = null;

    //客户端和服务器后续进行通信是服务器远程通信是通过流进行的写和读
    private InputStream inputStream;
    private OutputStream outputStream;
    private DataInputStream dataInputStream;
    private DataOutputStream dataOutputStream;
    //线程池的创建
    private ExecutorService recallPool = null;

    //当前连接下的channel
    private ConcurrentHashMap<String, Channel> channelMap = new ConcurrentHashMap<>();

    public Connection(String host, int port) throws IOException {
        socket = new Socket(host, port);
        //打开流
        inputStream = socket.getInputStream();
        outputStream = socket.getOutputStream();
        dataInputStream = new DataInputStream(inputStream);
        dataOutputStream = new DataOutputStream(outputStream);
        //Fixed：固定的
        recallPool = Executors.newFixedThreadPool(4);

        //有一个扫描线程，用于及时接收来自服务器的数据返回
        //一连接上就应该开始扫描
        Thread thread = new Thread(() -> {
            //只要连接还没有关闭就一直扫描
            try {
                while (!socket.isClosed()) {
                    Response response = readReturns();
                    //客户端收到的返回数据有两种，第一个是正确响应的结果还有一种是服务器推送来的消息
                    disBothAnswer(response);
                }
            } catch (SocketException e) {
                System.out.println("[Connection:Connection] 程序正常结束，连接正常断开");
            } catch (IOException | ClassNotFoundException e) {
                System.out.println("[Connection:Connection] 程序异常结束，连接异常断开");
                e.printStackTrace();
            }
        });
        //开启这个扫描线程
        thread.start();
    }

    public void closeConnection() {
        try {
            //线程池关闭
            recallPool.shutdownNow();
            //channel清空
            channelMap.clear();
            //关闭流
            inputStream.close();
            outputStream.close();
            socket.close();
        } catch (IOException e) {
            e.printStackTrace();
        }

    }

    private void disBothAnswer(Response response) throws IOException, ClassNotFoundException {
        if (response.getType() == 0xc) {
            SubScribeReturns subScribeReturns = (SubScribeReturns) BinaryTool.messageDeserialization(response.getPayload());
            //接收到服务器端推送的消息
            Channel channel = channelMap.get(subScribeReturns.getChannelId());
            if (channel == null) {
                throw new MqException("[Connection:disBothAnswer] channel不存在");
            }
            //将要处理的消息放入线程池去进行处理
            recallPool.submit(() -> {
                try {
                    channel.getConsume().handlerConsume(subScribeReturns.getConsumerTag(),
                            subScribeReturns.getBasicProperties(), subScribeReturns.getBody());
                } catch (IOException e) {
                    e.printStackTrace();
                }
            });
        } else {
            //服务器返回的响应
            BasicReturns basicReturns = (BasicReturns) BinaryTool.messageDeserialization(response.getPayload());
            //服务器返回的数据对应当前那个信道的
            Channel channel = channelMap.get(basicReturns.getChannelId());
            if (channel == null) {
                throw new MqException("[Connection:disBothAnswer] channel不存在");
            }
            //将服务器返回的数据放到channel对应的hash表中--并唤醒在等待的线程
            channel.notifyWait(basicReturns);
        }
    }

    //发送请求
    public void sendRequest(Request request) throws IOException {
        dataOutputStream.writeInt(request.getType());
        dataOutputStream.writeInt(request.getLength());
        dataOutputStream.write(request.getPayload());
        //写完之后立即刷新缓冲区，发送请求
        dataOutputStream.flush();
    }

    //读取响应
    public Response readReturns() throws IOException {
        //数据返回的操作是服务器通过流写回的
        Response response = new Response();
        response.setType(dataInputStream.readInt());
        response.setLength(dataInputStream.readInt());
        byte[] backData = new byte[response.getLength()];
        int actualLength = dataInputStream.read(backData);
        if (actualLength != response.getLength()) {
            throw new MqException("[Connection:readReturns] 预期数据读取与实际读取长度不符");
        }
        response.setPayload(backData);
        return response;
    }

    //添加channel
    public Channel createChannel() throws IOException {
        String channelId = "C-" + UUID.randomUUID();
        //这里的 this 表示当前那个 connection 调用了这个 createChannel 方法，this==当前的connection
        Channel channel = new Channel(channelId, this);
        channelMap.put(channelId, channel);
        //这里创建channel不仅在connection这边要保存外还需要通知服务器端
        boolean ok = channel.createChannel();
        if (!ok) {
            //走到这里表示在服务器端创建的 channel 失败
            System.out.println("[Connection:createChannel] channel创建失败！");
            channelMap.remove(channelId);
        }
        return channel;
    }

    public Socket getSocket() {
        return socket;
    }

    public void setSocket(Socket socket) {
        this.socket = socket;
    }
}
