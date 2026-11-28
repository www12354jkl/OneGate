package com.onegate.billing;

import org.apache.dubbo.config.spring.context.annotation.EnableDubbo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@EnableDubbo
public class OneGateBillingApplication {
    public static void main(String[] args) {
        SpringApplication.run(OneGateBillingApplication.class, args);
    }
}
