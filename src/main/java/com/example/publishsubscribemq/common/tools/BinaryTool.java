package com.example.publishsubscribemq.common.tools;

import java.io.*;

public class BinaryTool {
    //消息序列化
    public static byte[] messageSerializable(Object message) {
        try (ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream()) {
            try (ObjectOutputStream outputStream = new ObjectOutputStream(byteArrayOutputStream)) {//Object是用来向对象操作的
                outputStream.writeObject(message);
            }
            return byteArrayOutputStream.toByteArray();//将数据转化为字节数组
        } catch (IOException e) {
            e.printStackTrace();
        }
        return null;
    }

    //消息反序列化
    public static Object messageDeserialization(byte[] msg) throws IOException, ClassNotFoundException {
        Object object = null;
        try (ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(msg)) {
            try (ObjectInputStream objectInputStream = new ObjectInputStream(byteArrayInputStream)) {
                object = objectInputStream.readObject();
            }
        }
        return object;

    }
}
