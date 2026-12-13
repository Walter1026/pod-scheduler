package com.xxx.sched.server;

import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.sched.api.feign.SchedFeignConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.cloud.openfeign.EnableFeignClients;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableFeignClients(clients = ManagerAgentClient.class, defaultConfiguration = SchedFeignConfiguration.class)
public class SchedulerServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchedulerServerApplication.class, args);
    }
}
