package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Exchange;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import com.example.publishsubscribemq.mqserver.datacenter.DataManagement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;


@SpringBootTest
public class DataManagementTests {

    private DataManagement dataManagement=new DataManagement();
    /**
     * 表示在所有测试方法执行前执行
     */
    @BeforeEach
    void setUp(){
        PublishSubscribeMqApplication.context= SpringApplication.run(PublishSubscribeMqApplication.class);
        dataManagement.init();
    }

    /**
     * 表示在所有测试方法执行后执行
     */
    @AfterEach
    void tearDown(){
        PublishSubscribeMqApplication.context.close();
        dataManagement.deleteDB();
    }


    /**
     * 测试表
     */
    @Test
    void testInfo(){
        List<Exchange> exchange = dataManagement.selectAllInfoFromExchange();
        List<Binding> bindings = dataManagement.selectAllInfoFromBinding();
        List<MSGQueue> msgQueues = dataManagement.selectAllInfoFromMSGQueue();

        Assertions.assertEquals(1,exchange.size());
        Assertions.assertEquals("",exchange.get(0).getName());
        Assertions.assertEquals(ExchangeType.DIRECT,exchange.get(0).getType());
        Assertions.assertEquals(0,bindings.size());
        Assertions.assertEquals(0,msgQueues.size());

    }

    /**
     * 测试插入交换机
     */
    Exchange createExchange(){
        Exchange exchange=new Exchange();
        exchange.setName("测试交换机");
        exchange.setType(ExchangeType.FANOUT);
        exchange.setDurable(false);
        exchange.setAutoDelete(false);
        exchange.setArguments("测试交换机1","111");
        exchange.setArguments("测试交换机2","222");
        return exchange;
    }
    @Test
    void testInsertInfoToExchange(){
        dataManagement.insertInfoToExchange(createExchange());
        List<Exchange> exchanges = dataManagement.selectAllInfoFromExchange();
        Assertions.assertEquals(2,exchanges.size());
        Assertions.assertEquals("测试交换机",exchanges.get(1).getName());
        Assertions.assertEquals(ExchangeType.FANOUT,exchanges.get(1).getType());
        Assertions.assertEquals("111",exchanges.get(1).getArguments("测试交换机1"));
        Assertions.assertEquals(false,exchanges.get(1).getAutoDelete());
    }

    MSGQueue createQueue(){
        MSGQueue queue=new MSGQueue();
        queue.setName("测试队列");
        queue.setDurable(false);
        queue.setExclusive(false);
        queue.setAutoDelete(false);
        queue.setArguments("测试队列","111");
        return queue;
    }
    @Test
    void testInsertInfoToQueue(){
        dataManagement.insertInfoToMSGQueue(createQueue());
        List<MSGQueue> queues = dataManagement.selectAllInfoFromMSGQueue();
        Assertions.assertEquals(1,queues.size());
        Assertions.assertEquals("测试队列",queues.get(0).getName());
        Assertions.assertEquals(false,queues.get(0).getAutoDelete());
        Assertions.assertEquals("111",queues.get(0).getArguments("测试队列"));
    }
    Binding createBinding1(){
        Binding binding=new Binding();
        binding.setBindingKey("长江长江，我是黄河");
        binding.setExchangeName("aaa");
        binding.setQueueName("bbb");
        return binding;
    }
    Binding createBinding2(){
        Binding binding=new Binding();
        binding.setBindingKey("黄河黄河，我是长江");
        binding.setExchangeName("aaa1");
        binding.setQueueName("bbb1");
        return binding;
    }
    @Test
    void testInsertInfoToBinding(){
        dataManagement.insertInfoToBinding(createBinding1());
        dataManagement.insertInfoToBinding(createBinding2());
        List<Binding> bindings = dataManagement.selectAllInfoFromBinding();
        Assertions.assertEquals(2,bindings.size());
        Assertions.assertEquals("aaa",bindings.get(0).getExchangeName());
        Assertions.assertEquals("bbb",bindings.get(0).getQueueName());
        Assertions.assertEquals("长江长江，我是黄河",bindings.get(0).getBindingKey());
    }


}
