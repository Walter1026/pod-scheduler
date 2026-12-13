package com.xxx.agent;

import com.xxx.agent.api.ExecutorAgentClient;
import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.sched.api.SchedulerClient;
import com.xxx.sched.api.feign.SchedFeignConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.cloud.openfeign.EnableFeignClients;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableFeignClients(clients = {SchedulerClient.class, ManagerAgentClient.class, ExecutorAgentClient.class},
        defaultConfiguration = SchedFeignConfiguration.class)
public class PodAgentApplication {

    public static void main(String[] args) {
        SpringApplication.run(PodAgentApplication.class, args);
    }
}
