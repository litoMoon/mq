package com.example.publishsubscribemq.common;

import java.util.Arrays;

public class Response {
    //表示 virtualHost 中会被操作的方法
    private int type;
    //记录载荷的长度
    private int length;
    //根据请求和响应的不同，对应的载荷数据会不同
    private byte[] payload;

    public int getType() {
        return type;
    }

    public void setType(int type) {
        this.type = type;
    }

    public int getLength() {
        return length;
    }

    public void setLength(int length) {
        this.length = length;
    }

    public byte[] getPayload() {
        return payload;
    }

    public void setPayload(byte[] payload) {
        this.payload = payload;
    }

    @Override
    public String toString() {
        return "Response{" +
                "type=" + type +
                ", length=" + length +
                ", payload=" + Arrays.toString(payload) +
                '}';
    }
}
