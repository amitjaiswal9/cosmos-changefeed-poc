package com.example.disposition;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class ChangeFeedApp {
    public static void main(String[] args) throws InterruptedException {
        ConfigurableApplicationContext ctx = SpringApplication.run(ChangeFeedApp.class, args);
        // Keep JVM alive so Reactor/CFP threads can run
        Thread.currentThread().join();
    }
}
