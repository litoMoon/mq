package com.example.publishsubscribemq.mqclient;

import java.io.IOException;

//连接工厂
public class ConnectionFactory {
    //连接
    private Connection connection;
    //ip地址
    private String host;
    //端口号
    private int port;

    //在创建连接的时候会需要被指定服务器端的 ip 和端口号
    //直接将服务器端的ip地址和端口号通过参数传递过来
    public Connection newConnection() throws IOException {
        connection = new Connection(host, port);
        return connection;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public Connection getConnection() {
        return connection;
    }

    public void setConnection(Connection connection) {
        this.connection = connection;
    }
}
