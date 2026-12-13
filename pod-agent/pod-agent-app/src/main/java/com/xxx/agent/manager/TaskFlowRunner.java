package com.xxx.agent.manager;

import com.xxx.agent.api.ExecutorAgentClient;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.task.AgentTask;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.SchedulerClient;
import com.xxx.sched.api.dto.FailType;
import com.xxx.sched.api.dto.TaskReport;
import com.xxx.sched.api.feign.Remote;
import com.xxx.sched.api.feign.SchedHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * manager 负责单个任务的完整流程（方案 9.3）：读 stage -> 加载 OSS 文件，同时申请执行 Pod -> 下发任务 -> 等待结果 -> 进入下一阶段。
 * 单个阶段不重试，任何失败都直接标记 FAILED，由人工复盘后重提。
 */
@Component
public class TaskFlowRunner {
    private static final Logger log = LoggerFactory.getLogger(TaskFlowRunner.class);

    private final TaskRepository taskRepository;
    private final OssLoader ossLoader;
    private final ExecutorWaiter executorWaiter;
    private final ExecutorAgentClient executorClient;
    private final SchedulerClient schedulerClient;
    private final PodStateHolder stateHolder;
    private final AgentPodProperties pod;
    private final AgentProperties props;
    private final TaskDirs dirs;
    private final ExecutorService flowExecutor;
    private final ExecutorService ossExecutor;

    public TaskFlowRunner(TaskRepository taskRepository, OssLoader ossLoader, ExecutorWaiter executorWaiter,
                          ExecutorAgentClient executorClient, SchedulerClient schedulerClient, PodStateHolder stateHolder,
                          AgentPodProperties pod, AgentProperties props, TaskDirs dirs,
                          @Qualifier("flowExecutor") ExecutorService flowExecutor,
                          @Qualifier("ossExecutor") ExecutorService ossExecutor) {
        this.taskRepository = taskRepository;
        this.ossLoader = ossLoader;
        this.executorWaiter = executorWaiter;
        this.executorClient = executorClient;
        this.schedulerClient = schedulerClient;
        this.stateHolder = stateHolder;
        this.pod = pod;
        this.props = props;
        this.dirs = dirs;
        this.flowExecutor = flowExecutor;
        this.ossExecutor = ossExecutor;
    }

    public void runAsync(String taskId) {
        flowExecutor.execute(() -> {
            MDC.put(SchedHeaders.MDC_TASK_ID, taskId);
            try {
                run(taskId);
            } finally {
                MDC.remove(SchedHeaders.MDC_TASK_ID);
            }
        });
    }

    public void run(String taskId) {
        int finalStage = props.finalStage();
        int stage = 0;
        try {
            stage = taskRepository.getStage(taskId);
            log.info("task flow started at stage {}", stage);
            while (stage != finalStage) {
                stateHolder.updateStage(taskId, stage);
                runStage(taskId, stage);
                int next = taskRepository.getStage(taskId);
                if (next != stage + 1) {
                    throw new FlowException(FailType.AGENT_ERROR, null, "stage not advanced: " + stage + " -> " + next);
                }
                stage = next;
            }
            taskRepository.complete(taskId, pod.name());
            log.info("task COMPLETED");
            reportQuietly(TaskReport.completed(taskId, finalStage, pod.name()));
        } catch (FlowException e) {
            fail(taskId, stage, e.failType(), e.executor(), e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(taskId, stage, FailType.MANAGER_LOST, null, "manager agent shutting down");
        } catch (Exception e) {
            log.error("task flow error", e);
            fail(taskId, stage, FailType.AGENT_ERROR, null, String.valueOf(e.getMessage()));
        } finally {
            stateHolder.toIdle(taskId);
        }
    }

    private void fail(String taskId, int stage, FailType failType, PodRef executor, String message) {
        log.error("task FAILED at stage {}: {} {} (executor {})", stage, failType, message, executor == null ? "-" : executor.podName());
        try {
            taskRepository.fail(taskId, pod.name(), stage, failType, executor, message);
        } catch (Exception e) {
            log.error("mark task failed in db failed", e);
        }
        reportQuietly(TaskReport.failed(taskId, stage, failType,
                executor == null ? null : executor.podName(),
                executor == null ? null : executor.ip(),
                executor == null ? null : executor.nodeName(), message, pod.name()));
    }

    /** 单个阶段：不重试，任何失败都直接抛出 FlowException */
    void runStage(String taskId, int stage) throws Exception {
        Future<?> prepared = ossExecutor.submit(() -> {
            MDC.put(SchedHeaders.MDC_TASK_ID, taskId);
            try {
                ossLoader.ensureLoaded(taskId, stage);
            } finally {
                MDC.remove(SchedHeaders.MDC_TASK_ID);
            }
        });
        PodRef executor = null;
        boolean dispatched = false;
        try {
            executor = executorWaiter.acquire(taskId, stage, () -> ossLoader.estimatePrepareDeadline(taskId, stage),
                    () -> failedEarly(prepared));                           // OSS 加载已失败就不再等执行 Pod
            awaitPrepared(prepared);
            if (executor == null) {
                throw new FlowException(FailType.AGENT_ERROR, null, "executor acquisition aborted");
            }                         // 失败或超过按大小计算的时限时抛 OSS_LOAD_FAILED
            taskRepository.bindExecutor(taskId, pod.name(), executor);   // 写入 executor_pod/ip/node
            JobRequest job = buildJob(taskId, stage);
            PodRef target = executor;
            Remote.run(() -> executorClient.dispatch(target.uri(), job));
            dispatched = true;
            log.info("stage {} dispatched to executor {}", stage, executor.podName());
            JobReport report = executorWaiter.awaitReport(taskId, stage, executor); // 执行 Pod 消失时抛 EXECUTOR_LOST
            if (!report.success()) {
                throw new FlowException(report.failType() == null ? FailType.AGENT_ERROR : report.failType(), executor, report.message());
            }
            log.info("stage {} succeeded on executor {}", stage, executor.podName());
        } catch (FlowException e) {
            if (e.executor() == null && executor != null && dispatched) {
                throw new FlowException(e.failType(), executor, e.getMessage());
            }
            throw e;
        } catch (RuntimeException e) {
            // dispatch 调用失败等：记录执行 Pod，便于复盘
            throw new FlowException(FailType.AGENT_ERROR, executor, String.valueOf(e.getMessage()));
        } finally {
            prepared.cancel(true);
            if (executor != null && !dispatched) {
                executorWaiter.unreserveQuietly(executor, taskId);         // 还没下发任务，放弃占用
            }
            executorWaiter.clear(taskId, stage);
        }
    }

    private static boolean failedEarly(Future<?> prepared) {
        if (!prepared.isDone() || prepared.isCancelled()) {
            return false;
        }
        try {
            prepared.get();
            return false;
        } catch (Exception e) {
            return true;
        }
    }

    private void awaitPrepared(Future<?> prepared) throws InterruptedException {
        try {
            prepared.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof FlowException fe) {
                throw fe;
            }
            throw new FlowException(FailType.OSS_LOAD_FAILED, "oss load failed: " + cause.getMessage(), cause);
        }
    }

    JobRequest buildJob(String taskId, int stage) {
        AgentTask task = taskRepository.find(taskId).orElseThrow();
        long size = task.inputSizeBytes() == null ? 0 : task.inputSizeBytes();
        return new JobRequest(taskId, stage, pod.name(), pod.baseAddr(),
                dirs.inputDir(taskId, stage).toString(), dirs.outputDir(taskId, stage).toString(), size);
    }

    private void reportQuietly(TaskReport report) {
        try {
            Remote.call(() -> schedulerClient.reportTask(report));
        } catch (Exception e) {
            log.warn("report task to scheduler failed: {}", e.getMessage());
        }
    }
}
