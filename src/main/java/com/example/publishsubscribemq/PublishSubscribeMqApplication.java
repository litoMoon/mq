package com.example.publishsubscribemq;

import com.example.publishsubscribemq.mqserver.BrokerServer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.io.IOException;

@SpringBootApplication
public class PublishSubscribeMqApplication {

    //静态取Bean
    public static ConfigurableApplicationContext context;

    public static void main(String[] args) throws IOException {
        context = SpringApplication.run(PublishSubscribeMqApplication.class, args);

        //服务器代码
        BrokerServer brokerServer=new BrokerServer(9090);
        brokerServer.start();
    }

}
