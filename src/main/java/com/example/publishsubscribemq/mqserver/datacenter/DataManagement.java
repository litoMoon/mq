package com.example.publishsubscribemq.mqserver.datacenter;

import com.example.publishsubscribemq.PublishSubscribeMqApplication;
import com.example.publishsubscribemq.mqserver.mapper.MSGQueueMapper;
import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Exchange;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;

import java.io.File;
import java.util.List;

public class DataManagement {

    //获取 mapper 实例
    private MSGQueueMapper mapper;

    /**
     * 建表之前需要判断数据库是否存在
     */
    public void init() {
        File file = new File("./data");
        if (!file.exists()) file.mkdirs();
        mapper = PublishSubscribeMqApplication.context.getBean(MSGQueueMapper.class);
        if (!checkMetaFile()) {
            //创建表--在创建表之前已经手动创建了data目录，checkMetaFile也检查了meta.db这个数据库是否存在
            //当其不存在时，程序会自动给创建一个
            createTable();
            //创建默认表
            createDefaultData();
            System.out.println("[DataManagement:init] DataManagement 库、表初始化数据完成");
        } else {
            System.out.println("[DataManagement:init] DataManagement 数据库已存在");
        }

    }

    private boolean checkMetaFile() {
        File file = new File("./data/meta.db");
        return file.exists();
    }

    public void deleteDB() {
        File file = new File("./data/meta.db");
        boolean ret = file.delete();
        if (ret) {
            File fileD = new File("./data");
            if (fileD.exists() && fileD.isDirectory() && fileD.length() == 0) fileD.delete();
            System.out.println("[DataManagement:deleteDB] 数据库表删除成功");
            return;
        }
        System.out.println("[DataManagement:deleteDB] 数据库表删除失败");

    }

    /**
     * 建表
     */
    public void createTable() {
        System.out.println("[DataManagement:createTable] 正在创建 BindingTable");
        mapper.createBindingTable();
        System.out.println("[DataManagement:createTable] 正在创建 ExchangeTable");
        mapper.createExchangeTable();
        System.out.println("[DataManagement:createTable] 正在创建 MSGQueueTable");
        mapper.createMSGQueueTable();
    }

    /**
     * 默认的交换机记录
     */
    private void createDefaultData() {
        Exchange exchange = new Exchange();
        exchange.setName("");
        exchange.setAutoDelete(false);
        exchange.setType(ExchangeType.DIRECT);
        exchange.setDurable(false);
        exchange.setArguments("aaa", 1);
        exchange.setArguments("bbb", 2);
        mapper.insertInfoToExchange(exchange);
    }

    /**
     * 操作 exchange 表
     */
    public void insertInfoToExchange(Exchange exchange) {
        mapper.insertInfoToExchange(exchange);
    }

    public List<Exchange> selectAllInfoFromExchange() {
        return mapper.selectAllInfoFromExchange();
    }

    public void deleteInfoFromExchange(String name) {
        mapper.deleteInfoFromExchange(name);
    }

    /**
     * 操作 queue 表
     */
    public void insertInfoToMSGQueue(MSGQueue queue) {
        mapper.insertInfoToMSGQueue(queue);
    }

    public List<MSGQueue> selectAllInfoFromMSGQueue() {
        return mapper.selectAllInfoFromMSGQueue();
    }

    public void deleteInfoFromMSGQueue(String name) {
        mapper.deleteInfoFromMSGQueue(name);
    }

    /**
     * 操作 Binging 表
     */
    public void insertInfoToBinding(Binding binding) {
        mapper.insertInfoToBinding(binding);
    }

    public List<Binding> selectAllInfoFromBinding() {
        return mapper.selectAllInfoFromBinding();
    }

    public void deleteInfoFromBinding(Binding binding) {
        mapper.deleteInfoFromBinding(binding);
    }


}
