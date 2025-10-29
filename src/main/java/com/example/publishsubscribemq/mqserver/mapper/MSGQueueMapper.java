package com.example.publishsubscribemq.mqserver.mapper;

import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Exchange;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

@Mapper
public interface MSGQueueMapper {
    void createExchangeTable();

    void createMSGQueueTable();

    void createBindingTable();

    void insertInfoToExchange(Exchange exchange);

    List<Exchange> selectAllInfoFromExchange();

    void deleteInfoFromExchange(String exchangeName);

    void insertInfoToMSGQueue(MSGQueue msgQueue);

    List<MSGQueue> selectAllInfoFromMSGQueue();

    void deleteInfoFromMSGQueue(String msgName);

    void insertInfoToBinding(Binding binding);

    List<Binding> selectAllInfoFromBinding();

    void deleteInfoFromBinding(Binding binding);
}
