package com.example.publishsubscribemq.common.arguments;

import java.io.Serializable;

//这个类表示的是所有请求的公共类
public class BasicArguments implements Serializable{
    protected String rid;
    protected String channelId;

    public String getRid() {
        return rid;
    }

    public void setRid(String rid) {
        this.rid = rid;
    }

    public String getChannelId() {
        return channelId;
    }

    public void setChannelId(String channelId) {
        this.channelId = channelId;
    }
}
