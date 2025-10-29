package com.example.publishsubscribemq.mqserver.core;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@Getter
@Setter
public class MSGQueue {
    //身份标识
    private String name;
    //是否自动删除
    private Boolean autoDelete = false;
    //是否持久化
    private Boolean durable = false;
    //唯一被使用--独占功能
    private Boolean exclusive = false;
    //扩展参数
    private Map<String, Object> arguments = new HashMap<>();
    //订阅人信息
    private List<ConsumerEnv> consumerEnvsList = new ArrayList<>();
    //这个是原子的操作起来线程安全
    private AtomicInteger consumerSeq = new AtomicInteger(0);

    //新增订阅人
    public void addConsumer(ConsumerEnv consumerEnv) {
        synchronized (this) {
            consumerEnvsList.add(consumerEnv);
        }
    }

    //删除订阅人
    //获取当前订阅人信息-->去进行消费消息
    public ConsumerEnv getConsumeEnv() {
        if (consumerEnvsList.size() == 0) {
            return null;
        }
        synchronized (this) {
            int index = consumerSeq.get() % consumerEnvsList.size();
            consumerSeq.getAndIncrement();
            return consumerEnvsList.get(index);
        }

    }

    public String getArguments() {
        ObjectMapper objectMapper = new ObjectMapper();
        try {
            return objectMapper.writeValueAsString(arguments);
        } catch (JsonProcessingException e) {
            e.printStackTrace();
        }
        return "{}";
    }

    public void setArguments(String arguments) {
        ObjectMapper objectMapper = new ObjectMapper();
        try {
            this.arguments = objectMapper.readValue(arguments, new TypeReference<Map<String, Object>>() {
            });
        } catch (JsonProcessingException e) {
            e.printStackTrace();
        }
    }

    public void setArguments(Map<String, Object> arguments) {
        this.arguments = arguments;
    }

    public void setArguments(String key, Object value) {
        arguments.put(key, value);
    }

    public Object getArguments(String key) {
        return arguments.get(key);
    }

}
