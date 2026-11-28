package com.onegate.gateway;

import org.apache.dubbo.config.spring.context.annotation.EnableDubbo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@EnableDubbo
public class OneGateGatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(OneGateGatewayApplication.class, args);
    }
}
