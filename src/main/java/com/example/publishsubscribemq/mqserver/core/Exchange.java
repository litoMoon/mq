package com.example.publishsubscribemq.mqserver.core;

import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
public class Exchange {
    //用于身份的唯一标识
    private String name;
    //交换机类型
    private ExchangeType type = ExchangeType.DIRECT;
    //是否持久化
    private Boolean durable = false;
    //自动删除
    private Boolean autoDelete = false;
    //扩展参数
    private Map<String, Object> arguments = new HashMap<>();

    public String getArguments() {
        ObjectMapper objectMapper = new ObjectMapper();
        try {
            return objectMapper.writeValueAsString(arguments);
        } catch (JsonProcessingException e) {
            e.printStackTrace();
        }
        return "{}";
    }

    //当从数据库中读取到数据时，数据库中的数据为原始 map 类型的 arguments 序列化为的
    public void setArguments(String arguments) {
        ObjectMapper objectMapper = new ObjectMapper();
        try {
            this.arguments = objectMapper.readValue(arguments, new TypeReference<Map<String, Object>>() {
            });
        } catch (JsonProcessingException e) {
            e.printStackTrace();
        }
    }

    public void setArguments(String key, Object value) {
        arguments.put(key, value);
    }

    public void setArguments(Map<String, Object> arguments) {
        this.arguments = arguments;
    }

    public Object getArguments(String key) {
        return arguments.get(key);
    }
}
