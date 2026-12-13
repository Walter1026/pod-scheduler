package com.xxx.agent.executor;

import com.xxx.agent.api.ManagerAgentClient;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.manager.TaskDirs;
import com.xxx.agent.task.ExecRecordRepository;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.FailType;
import com.xxx.sched.api.feign.Remote;
import com.xxx.sched.api.feign.SchedHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;

/**
 * executor 执行、监控与冻结（方案 9.4）。成功：推进 stage，回到空闲；失败：冻结现场（不 cancel 算法、不清理目录、不回到空闲）。
 */
@Component
public class JobRunner {
    private static final Logger log = LoggerFactory.getLogger(JobRunner.class);
    private static final int MAX_JOB_HISTORY = 50;

    private final AlgorithmClient algorithmClient;
    private final PodStateHolder stateHolder;
    private final ExecRecordRepository recordRepository;
    private final TaskRepository taskRepository;
    private final ManagerAgentClient managerClient;
    private final AgentPodProperties pod;
    private final AgentProperties props;
    private final BootInfo bootInfo;
    private final TaskDirs dirs;
    private final ExecutorService jobExecutor;
    /** taskId -> 最近执行情况，供 getJob 查询 */
    private final Map<String, JobStatusView> jobs = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, JobStatusView> eldest) {
            return size() > MAX_JOB_HISTORY;
        }
    });

    public JobRunner(AlgorithmClient algorithmClient, PodStateHolder stateHolder, ExecRecordRepository recordRepository,
                     TaskRepository taskRepository, ManagerAgentClient managerClient, AgentPodProperties pod,
                     AgentProperties props, BootInfo bootInfo, TaskDirs dirs,
                     @Qualifier("jobExecutor") ExecutorService jobExecutor) {
        this.algorithmClient = algorithmClient;
        this.stateHolder = stateHolder;
        this.recordRepository = recordRepository;
        this.taskRepository = taskRepository;
        this.managerClient = managerClient;
        this.pod = pod;
        this.props = props;
        this.bootInfo = bootInfo;
        this.dirs = dirs;
        this.jobExecutor = jobExecutor;
    }

    public void executeAsync(JobRequest job) {
        update(job, JobStatusView.RUNNING, null, null, 0.0);
        jobExecutor.execute(() -> {
            MDC.put(SchedHeaders.MDC_TASK_ID, job.taskId());
            try {
                execute(job);
            } finally {
                MDC.remove(SchedHeaders.MDC_TASK_ID);
            }
        });
    }

    /** 调用前状态已由 controller 切到 RUNNING */
    void execute(JobRequest job) {
        AgentProperties.AlgoTimeout cfg = props.timeoutOf(pod.algorithm());
        Duration timeout = cfg.timeoutFor(job.inputSizeBytes());
        long recordId = -1;
        try {
            recordId = recordRepository.start(job, pod.name(), pod.ip(), pod.node(), bootInfo.bootId(),
                    (int) timeout.toSeconds(), dirs.logDir(job.taskId()).toString());
            stateHolder.bindExecRecord(job.taskId(), recordId);
            log.info("job started: stage={}, size={}B, timeout={}, stall={}", job.stage(), job.inputSizeBytes(), timeout, cfg.stall());
            algorithmClient.run(job, Map.of("algorithm", pod.algorithm()));
            JobOutcome outcome = monitor(job, timeout, cfg.stall());              // 每 5s 查询 status
            if (outcome.succeeded()) {
                advanceStageWithRetry(job);                                      // CAS stage -> stage+1
                recordRepository.finish(recordId, ExecRecordRepository.SUCCESS, null, null);
                update(job, JobStatusView.SUCCESS, null, null, 1.0);
                notifyManagerQuietly(job, JobReport.success(job, pod.name(), bootInfo.bootId()));
                stateHolder.toIdle(job.taskId());
                log.info("job succeeded, stage advanced {} -> {}", job.stage(), job.stage() + 1);
            } else {
                freeze(job, recordId, outcome.failType(), outcome.message());
            }
        } catch (StageUpdateException e) {
            freeze(job, recordId, FailType.STAGE_UPDATE_FAILED, e.getMessage());
        } catch (Exception e) {
            log.error("job error", e);
            freeze(job, recordId, FailType.AGENT_ERROR, String.valueOf(e.getMessage()));
        }
    }

    /** 监控算法：FAILED / 超时 / 无进展 / 崩溃 */
    JobOutcome monitor(JobRequest job, Duration timeout, Duration stall) throws InterruptedException {
        long start = System.currentTimeMillis();
        long lastProgressAt = start;
        Object lastProgress = null;
        int unreachable = 0;
        AgentProperties.Executor cfg = props.executor();
        while (true) {
            Thread.sleep(cfg.statusPollInterval().toMillis());
            long now = System.currentTimeMillis();
            try {
                AlgoStatus s = algorithmClient.status(job.taskId());
                unreachable = 0;
                if (AlgoStatus.SUCCEEDED.equals(s.state())) {
                    return JobOutcome.success();
                }
                if (AlgoStatus.FAILED.equals(s.state())) {
                    return JobOutcome.failed(FailType.ALGO_FAILED, s.message());
                }
                Object progress = Objects.toString(s.progress()) + "/" + Objects.toString(s.processedFrames());
                if (!progress.equals(lastProgress)) {
                    lastProgress = progress;
                    lastProgressAt = now;
                    update(job, JobStatusView.RUNNING, null, null, s.progress());
                }
            } catch (AlgorithmClient.AlgoTaskNotFoundException e) {
                return JobOutcome.failed(FailType.ALGO_CRASHED, "algorithm lost the task (container restarted?)");
            } catch (AlgorithmClient.AlgorithmUnavailableException e) {
                if (++unreachable >= cfg.crashThreshold()) {
                    return JobOutcome.failed(FailType.ALGO_CRASHED, "algorithm unreachable " + unreachable + " times: " + e.getMessage());
                }
            }
            if (now - start > timeout.toMillis()) {
                return JobOutcome.failed(FailType.ALGO_TIMEOUT, "exceeded timeout " + timeout + " (algorithm not killed)");
            }
            if (now - lastProgressAt > stall.toMillis()) {
                return JobOutcome.failed(FailType.ALGO_STALLED, "no progress for " + stall + " (algorithm not killed)");
            }
        }
    }

    void advanceStageWithRetry(JobRequest job) {
        AgentProperties.Executor cfg = props.executor();
        Exception last = null;
        for (int i = 0; i < cfg.stageUpdateRetries(); i++) {
            try {
                if (taskRepository.advanceStage(job.taskId(), job.stage(), job.stage() + 1)) {
                    return;
                }
                int current = taskRepository.getStage(job.taskId());
                if (current == job.stage() + 1) {
                    return;                                                       // 已经推进过（重复执行）
                }
                throw new StageUpdateException("stage CAS failed: expected " + job.stage() + ", db has " + current, null);
            } catch (StageUpdateException e) {
                throw e;
            } catch (Exception e) {
                last = e;
                log.warn("advance stage failed (attempt {}): {}", i + 1, e.getMessage());
                try {
                    Thread.sleep(cfg.stageUpdateBackoff().toMillis() * (i + 1));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        throw new StageUpdateException("advance stage failed after retries: " + (last == null ? "" : last.getMessage()), last);
    }

    /** 冻结：不 cancel 算法、不清理目录、不回到空闲，等待人工处理 */
    private void freeze(JobRequest job, long recordId, FailType type, String message) {
        try {
            stateHolder.toFailed(job.taskId(), type, message);                  // busy 仍为 true
        } catch (Exception e) {
            log.error("freeze state failed", e);
        }
        update(job, JobStatusView.FAILED, type, message, null);
        if (recordId > 0) {
            try {
                recordRepository.finish(recordId, ExecRecordRepository.FAILED, type, message);
            } catch (Exception e) {
                log.error("update exec record failed", e);
            }
        }
        notifyManagerQuietly(job, JobReport.failed(job, pod.name(), bootInfo.bootId(), type, message));
    }

    private void notifyManagerQuietly(JobRequest job, JobReport report) {
        for (int i = 0; i < 3; i++) {
            try {
                Remote.call(() -> managerClient.reportJob(URI.create(job.managerAddr()), report));
                return;
            } catch (Exception e) {
                log.warn("report job to manager failed (attempt {}): {}", i + 1, e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        // manager 消失时可忽略：manager 会通过 getJob 轮询，或已被判 MANAGER_LOST
    }

    private void update(JobRequest job, String result, FailType failType, String message, Double progress) {
        jobs.put(job.taskId(), new JobStatusView(job.taskId(), job.stage(), result, stateHolder.current().state(),
                bootInfo.bootId(), failType, message, progress));
    }

    public JobStatusView view(String taskId) {
        JobStatusView v = jobs.get(taskId);
        if (v == null) {
            return null;
        }
        return new JobStatusView(v.taskId(), v.stage(), v.result(), stateHolder.current().state(), v.bootId(), v.failType(),
                v.message(), v.progress());
    }
}
