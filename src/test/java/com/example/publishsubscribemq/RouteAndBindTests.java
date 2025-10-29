package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.core.Binding;
import com.example.publishsubscribemq.mqserver.core.Router;
import com.example.publishsubscribemq.mqserver.core.enums.ExchangeType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
public class RouteAndBindTests {
    Router router=null;
    Binding binding=null;
    @BeforeEach
    public void setUp(){
        router=new Router();
        binding=new Binding();
    }
    @AfterEach
    public void tearDown(){
        router=null;
        binding=null;
    }
    @Test
    public void routeTest1(){
        binding.setBindingKey("aaa");
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa",binding));
    }
    @Test
    public void routeTest2(){
        binding.setBindingKey("aaa.*.*.bbb");
        Assertions.assertFalse(router.checkExchangeType(ExchangeType.TOPIC,"aaa.bbb",binding));
    }
    @Test
    public void routeTest3(){
        binding.setBindingKey("*.aaa.bbb.#");
        router.checkExchangeType(ExchangeType.TOPIC,"aaa.aaa.bbb",binding);
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa.aaa.bbb",binding));
    }
    @Test
    public void routeTest4(){
        binding.setBindingKey("aaa.#");
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa.bbb.ccc",binding));
    }
    @Test
    public void routeTest5(){
        binding.setBindingKey("aaa.#.bbb");
        router.checkExchangeType(ExchangeType.TOPIC,"aaa",binding);
        Assertions.assertFalse(router.checkExchangeType(ExchangeType.TOPIC,"aaa",binding));
    }
    @Test
    public void routeTest6(){
        binding.setBindingKey("#");
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa.bbb.ccc",binding));
    }
    @Test
    public void routeTest7(){
        binding.setBindingKey("#.aaa");
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa",binding));
    }
    @Test
    public void routeTest8(){
        binding.setBindingKey("*.aaa.bbb");
        Assertions.assertFalse(router.checkExchangeType(ExchangeType.TOPIC,"aaa.bbb",binding));
    } @Test
    public void routeTest9(){
        binding.setBindingKey("aaa.#.ccc");
        Assertions.assertFalse(router.checkExchangeType(ExchangeType.TOPIC,"aaa",binding));
    } @Test
    public void routeTest10(){
        binding.setBindingKey("aaa.#.ccc");
        Assertions.assertTrue(router.checkExchangeType(ExchangeType.TOPIC,"aaa.ccc",binding));
    }



}
