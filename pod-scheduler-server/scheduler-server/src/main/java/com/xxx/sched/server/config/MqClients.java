package com.xxx.sched.server.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * RocketMQ 5.x 客户端（gRPC，连接 Proxy）。懒加载：MQ 不可用时 scheduler 仍能启动，主节点循环中会不断重试创建。
 */
@Component
public class MqClients implements DisposableBean {
    private static final Logger log = LoggerFactory.getLogger(MqClients.class);

    private final SchedulerProperties.RocketMq props;
    private final ObjectMapper objectMapper;
    private final ClientServiceProvider provider = ClientServiceProvider.loadService();
    private volatile SimpleConsumer consumer;
    private volatile Producer producer;

    public MqClients(SchedulerProperties props, ObjectMapper objectMapper) {
        this.props = props.rocketmq();
        this.objectMapper = objectMapper;
    }

    public SimpleConsumer consumer() throws ClientException {
        SimpleConsumer c = consumer;
        if (c == null) {
            synchronized (this) {
                if (consumer == null) {
                    consumer = provider.newSimpleConsumerBuilder()
                            .setClientConfiguration(clientConfig())
                            .setConsumerGroup(props.consumerGroup())
                            .setAwaitDuration(props.awaitDuration())             // 长轮询等待时间
                            .setSubscriptionExpressions(Map.of(props.topic(), FilterExpression.SUB_ALL))
                            .build();
                    log.info("rocketmq simple consumer created: endpoints={}, group={}, topic={}",
                            props.endpoints(), props.consumerGroup(), props.topic());
                }
                c = consumer;
            }
        }
        return c;
    }

    public Producer producer() throws ClientException {
        Producer p = producer;
        if (p == null) {
            synchronized (this) {
                if (producer == null) {
                    producer = provider.newProducerBuilder()
                            .setClientConfiguration(clientConfig())
                            .setTopics(props.topic())
                            .build();
                }
                p = producer;
            }
        }
        return p;
    }

    /** 发送 {"taskId": "..."}，Message Key = taskId */
    public String sendTask(String taskId) throws Exception {
        byte[] body = objectMapper.writeValueAsString(Map.of("taskId", taskId)).getBytes(StandardCharsets.UTF_8);
        Message message = provider.newMessageBuilder()
                .setTopic(props.topic())
                .setKeys(taskId)
                .setBody(body)
                .build();
        SendReceipt receipt = producer().send(message);
        log.info("task message sent: taskId={}, messageId={}", taskId, receipt.getMessageId());
        return receipt.getMessageId().toString();
    }

    private ClientConfiguration clientConfig() {
        return ClientConfiguration.newBuilder().setEndpoints(props.endpoints()).build();
    }

    @Override
    public void destroy() {
        closeQuietly(consumer);
        closeQuietly(producer);
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c != null) {
            try {
                c.close();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }
}
