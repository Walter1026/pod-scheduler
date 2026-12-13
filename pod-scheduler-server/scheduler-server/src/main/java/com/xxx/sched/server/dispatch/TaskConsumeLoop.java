package com.xxx.sched.server.dispatch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.AssignTaskRequest;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.feign.PodBusyException;
import com.xxx.sched.api.feign.Remote;
import com.xxx.sched.api.feign.RemoteCallException;
import com.xxx.sched.api.feign.RemoteUnavailableException;
import com.xxx.sched.api.feign.SchedHeaders;
import com.xxx.sched.server.config.MqClients;
import com.xxx.sched.server.config.SchedulerProperties;
import com.xxx.sched.server.leader.LeaderElector;
import com.xxx.sched.server.pool.PodPool;
import com.xxx.sched.server.pool.PodView;
import com.xxx.sched.server.pool.PoolKey;
import com.xxx.sched.server.task.Task;
import com.xxx.sched.server.task.TaskService;
import com.xxx.sched.server.task.TaskStatus;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 任务消费循环（方案 8.3，只在主节点运行）。循环线程只负责 receive，每条消息交给 dispatchExecutor 异步处理。
 * 只在有空闲 manager 时 receive，避免消息被反复退回进入死信队列。
 */
@Component
public class TaskConsumeLoop {
    private static final Logger log = LoggerFactory.getLogger(TaskConsumeLoop.class);

    private final MqClients mq;
    private final PodPool podPool;
    private final TaskService taskService;
    private final ManagerAgentClient managerClient;
    private final LeaderElector leaderElector;
    private final DispatchSignal signal;
    private final ExecutorService dispatchExecutor;
    private final SchedulerProperties.Dispatch props;
    private final ObjectMapper objectMapper;
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile boolean running;
    private volatile Thread thread;

    public TaskConsumeLoop(MqClients mq, PodPool podPool, TaskService taskService, ManagerAgentClient managerClient,
                           LeaderElector leaderElector, DispatchSignal signal, ExecutorService dispatchExecutor,
                           SchedulerProperties props, ObjectMapper objectMapper) {
        this.mq = mq;
        this.podPool = podPool;
        this.taskService = taskService;
        this.managerClient = managerClient;
        this.leaderElector = leaderElector;
        this.signal = signal;
        this.dispatchExecutor = dispatchExecutor;
        this.props = props.dispatch();
        this.objectMapper = objectMapper;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        thread = new Thread(this::loop, "task-consume-loop");
        thread.setDaemon(true);
        thread.start();
        log.info("task consume loop started");
    }

    public synchronized void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
            thread = null;
            log.info("task consume loop stopped");
        }
    }

    public boolean isRunning() {
        return running;
    }

    public int inFlight() {
        return inFlight.get();
    }

    private void loop() {
        while (running && Thread.currentThread() == thread) {          // 旧线程在切主后自动退出
            if (!leaderElector.isLeader()) {                                // 本地安全窗口过期：暂停，等待续约或被撤销
                signal.awaitQuietly(Duration.ofMillis(500));
                continue;
            }
            int capacity = Math.min(podPool.idleCount(PoolKey.MANAGER) - inFlight.get(), props.receiveBatch());
            if (capacity <= 0) {
                signal.awaitQuietly(Duration.ofMillis(500));
                continue;
            }
            try {
                SimpleConsumer consumer = mq.consumer();
                List<MessageView> messages = consumer.receive(capacity, props.receiveInvisible());
                for (MessageView msg : messages) {
                    inFlight.incrementAndGet();
                    try {
                        dispatchExecutor.execute(() -> {
                            try {
                                handle(consumer, msg);
                            } finally {
                                inFlight.decrementAndGet();
                            }
                        });
                    } catch (RuntimeException e) {
                        inFlight.decrementAndGet();
                        throw e;
                    }
                }
            } catch (Exception e) {
                if (!running || Thread.currentThread().isInterrupted()) {
                    break;
                }
                log.warn("receive failed: {}", e.getMessage());
                sleepQuietly(1000);
            }
        }
    }

    void handle(SimpleConsumer consumer, MessageView msg) {
        String taskId = decode(msg);
        if (taskId == null) {
            log.error("invalid task message, ack and drop: messageId={}", msg.getMessageId());
            ack(consumer, msg);
            return;
        }
        MDC.put(SchedHeaders.MDC_TASK_ID, taskId);
        Optional<PodView> manager = Optional.empty();
        try {
            Task task = taskService.createFromSourceIfAbsent(taskId);
            if (task.status() != TaskStatus.WAITING) {                       // 运行中、已失败（需人工重提）或已完成
                log.info("task is {}, ack: taskId={}", task.status(), taskId);
                ack(consumer, msg);
                return;
            }
            if (!leaderElector.isLeader()) {
                delay(consumer, msg, props.retryDelay());
                return;
            }
            manager = podPool.reserve(PoolKey.MANAGER, taskId);
            if (manager.isEmpty()) {
                delay(consumer, msg, props.retryDelay());
                return;
            }
            PodView m = manager.get();
            ApiResult<AssignResult> resp = Remote.call(() ->
                    managerClient.assignTask(m.baseUri(), new AssignTaskRequest(taskId, m.podName())));
            AssignResult result = resp == null ? null : resp.data();
            if (result != AssignResult.ACCEPTED) {
                podPool.unreserve(m.podName());
            }
            log.info("assign task to manager {}: result={}", m.podName(), result);
            ack(consumer, msg);
        } catch (PodBusyException | RemoteUnavailableException | RemoteCallException e) {
            manager.ifPresent(m -> {
                podPool.unreserve(m.podName());
                podPool.markSuspect(m.podName(), props.suspectDuration());
            });
            log.warn("assign task failed, retry later: {}", e.getMessage());
            delay(consumer, msg, props.retryDelay());
            signal.wake();
        } catch (Exception e) {
            manager.ifPresent(m -> podPool.unreserve(m.podName()));
            log.error("handle task message failed, retry later", e);
            delay(consumer, msg, props.retryDelay());
        } finally {
            MDC.remove(SchedHeaders.MDC_TASK_ID);
        }
    }

    private String decode(MessageView msg) {
        try {
            ByteBuffer buf = msg.getBody().duplicate();
            byte[] bytes = new byte[buf.remaining()];
            buf.get(bytes);
            JsonNode node = objectMapper.readTree(new String(bytes, StandardCharsets.UTF_8));
            String taskId = node.path("taskId").asText(null);
            return taskId == null || taskId.isBlank() ? null : taskId;
        } catch (Exception e) {
            return null;
        }
    }

    private void ack(SimpleConsumer consumer, MessageView msg) {
        try {
            consumer.ack(msg);
        } catch (Exception e) {
            log.warn("ack failed (message will be redelivered, db status guards duplicates): {}", e.getMessage());
        }
    }

    private void delay(SimpleConsumer consumer, MessageView msg, Duration duration) {
        try {
            consumer.changeInvisibleDuration(msg, duration);
        } catch (Exception e) {
            log.warn("changeInvisibleDuration failed: {}", e.getMessage());
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
