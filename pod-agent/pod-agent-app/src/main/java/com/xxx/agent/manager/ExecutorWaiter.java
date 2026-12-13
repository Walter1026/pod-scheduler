package com.xxx.agent.manager;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.api.ExecutorAgentClient;
import com.xxx.agent.api.dto.ExecutorAssignment;
import com.xxx.agent.api.dto.JobReport;
import com.xxx.agent.api.dto.JobStatusView;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.core.NacosRegistrar;
import com.xxx.sched.api.SchedulerClient;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import com.xxx.sched.api.dto.ExecutorApplyRequest;
import com.xxx.sched.api.dto.FailType;
import com.xxx.sched.api.feign.NotLeaderException;
import com.xxx.sched.api.feign.PodBusyException;
import com.xxx.sched.api.feign.Remote;
import com.xxx.sched.api.feign.RemoteCallException;
import com.xxx.sched.api.feign.RemoteUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * manager 侧：申请执行 Pod -> 等回调 -> reserve；以及等待执行结果、判定执行 Pod 消失（方案 9.3）。
 */
@Component
public class ExecutorWaiter {
    private static final Logger log = LoggerFactory.getLogger(ExecutorWaiter.class);

    private final SchedulerClient schedulerClient;
    private final ExecutorAgentClient executorClient;
    private final NacosRegistrar registrar;
    private final AgentPodProperties pod;
    private final AgentProperties.Manager props;
    private final Map<String, BlockingQueue<ExecutorAssignment>> assignments = new ConcurrentHashMap<>();
    private final Map<String, BlockingQueue<JobReport>> reports = new ConcurrentHashMap<>();

    public ExecutorWaiter(SchedulerClient schedulerClient, ExecutorAgentClient executorClient, NacosRegistrar registrar,
                          AgentPodProperties pod, AgentProperties props) {
        this.schedulerClient = schedulerClient;
        this.executorClient = executorClient;
        this.registrar = registrar;
        this.pod = pod;
        this.props = props.manager();
    }

    private static String key(String taskId, int stage) {
        return taskId + ":" + stage;
    }

    /**
     * 申请执行 Pod 并完成 reserve。不设上限（自然反压）：申请每 30s 幂等重发；收到 409 就重新申请；NOT_LEADER 时 3s 后重试。
     *
     * @param prepareDeadline 计算 reserve 请求中 prepareDeadline 的函数（视频大小可能在下载过程中才知道）
     * @param abort           返回 true 时放弃申请（例如 OSS 加载已失败），此时返回 null
     */
    public PodRef acquire(String taskId, int stage, LongSupplier prepareDeadline, BooleanSupplier abort) throws InterruptedException {
        String key = key(taskId, stage);
        BlockingQueue<ExecutorAssignment> queue = new LinkedBlockingQueue<>();
        assignments.put(key, queue);
        reports.put(key, new LinkedBlockingQueue<>());              // 提前登记，防止结果比 awaitReport 先到
        ExecutorApplyRequest request = new ExecutorApplyRequest(taskId, stage, pod.name(), pod.baseAddr());
        try {
            long nextApplyAt = 0;
            while (true) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException();
                }
                if (abort.getAsBoolean()) {
                    cancelApplyQuietly(taskId, stage);
                    return null;
                }
                long now = System.currentTimeMillis();
                if (now >= nextApplyAt) {
                    nextApplyAt = now + apply(request);
                }
                long wait = Math.max(50, Math.min(1000, nextApplyAt - System.currentTimeMillis()));
                ExecutorAssignment a = queue.poll(wait, TimeUnit.MILLISECONDS);
                if (a == null) {
                    continue;
                }
                PodRef ref = PodRef.of(a);
                try {
                    Remote.call(() -> executorClient.reserve(ref.uri(),
                            new ReserveRequest(taskId, stage, pod.name(), pod.baseAddr(), prepareDeadline.getAsLong())));
                    log.info("executor {} reserved for {}", ref.podName(), key);
                    cancelApplyQuietly(taskId, stage);              // 清掉可能因重发而重复排队的申请
                    return ref;
                } catch (PodBusyException | RemoteUnavailableException | RemoteCallException e) {
                    log.warn("reserve executor {} failed, apply again: {}", ref.podName(), e.getMessage());
                    nextApplyAt = 0;
                }
            }
        } finally {
            assignments.remove(key, queue);
        }
    }

    /** @return 下次重发的间隔（毫秒） */
    private long apply(ExecutorApplyRequest request) {
        try {
            ApiResult<Void> r = Remote.call(() -> schedulerClient.applyExecutor(request));
            if (r != null && (ErrorCodes.REJECTED.equals(r.code()) || ErrorCodes.STALE.equals(r.code()))) {
                throw new FlowException(FailType.AGENT_ERROR, null, "executor apply rejected by scheduler: " + r.code() + " " + r.message());
            }
            return props.applyResendInterval().toMillis();
        } catch (NotLeaderException e) {
            log.info("scheduler not leader, retry in {}", props.retryDelay());
            return props.retryDelay().toMillis();
        } catch (RemoteUnavailableException | RemoteCallException e) {
            log.warn("apply executor failed, retry in {}: {}", props.retryDelay(), e.getMessage());
            return props.retryDelay().toMillis();
        } catch (IllegalStateException e) {
            // LoadBalancer 找不到 scheduler-server 实例（切主空窗）
            log.warn("no scheduler available, retry in {}: {}", props.retryDelay(), e.getMessage());
            return props.retryDelay().toMillis();
        }
    }

    /** scheduler 回调：分配到执行 Pod */
    public boolean onAssigned(ExecutorAssignment a) {
        BlockingQueue<ExecutorAssignment> q = assignments.get(key(a.taskId(), a.stage()));
        if (q == null) {
            log.info("assignment {}:{} -> {} is not expected, reject", a.taskId(), a.stage(), a.podName());
            return false;
        }
        return q.offer(a);
    }

    /** executor 回调：执行结果 */
    public boolean onReport(JobReport r) {
        BlockingQueue<JobReport> q = reports.get(key(r.taskId(), r.stage()));
        if (q == null) {
            log.info("job report {}:{} is not expected, ignore", r.taskId(), r.stage());
            return false;
        }
        return q.offer(r);
    }

    /**
     * 等待 job-reports 回调，同时轮询 getJob 兜底。manager 不设执行时长上限（执行超时由 executor 判定）。
     * 执行 Pod 在 Nacos 中消失且 getJob 无法访问，或 bootId 变化，并持续超过宽限期 -> EXECUTOR_LOST。
     */
    public JobReport awaitReport(String taskId, int stage, PodRef executor) throws InterruptedException {
        String key = key(taskId, stage);
        BlockingQueue<JobReport> queue = reports.computeIfAbsent(key, k -> new LinkedBlockingQueue<>());
        long lostSince = 0;
        long nextPollAt = System.currentTimeMillis() + props.jobPollInterval().toMillis();
        try {
            while (true) {
                JobReport r = queue.poll(props.lostCheckInterval().toMillis(), TimeUnit.MILLISECONDS);
                if (r != null && Objects.equals(r.podName(), executor.podName())) {
                    return r;
                }
                long now = System.currentTimeMillis();
                Liveness nacos = checkNacos(executor);
                boolean poll = now >= nextPollAt || nacos != Liveness.ALIVE;
                Liveness direct = Liveness.UNKNOWN;
                if (poll) {
                    nextPollAt = now + props.jobPollInterval().toMillis();
                    Optional<JobReport> polled = Optional.empty();
                    try {
                        ApiResult<JobStatusView> v = Remote.call(() -> executorClient.getJob(executor.uri(), taskId));
                        JobStatusView view = v == null ? null : v.data();
                        if (view != null && executor.bootId() != null && !executor.bootId().equals(view.bootId())) {
                            direct = Liveness.RESTARTED;
                        } else {
                            direct = Liveness.ALIVE;
                            polled = toReport(view, executor, stage);
                        }
                    } catch (RemoteCallException e) {
                        direct = Liveness.ALIVE;                    // 能访问，只是不认识这个任务（例如已被回收的历史）
                    } catch (RemoteUnavailableException e) {
                        direct = Liveness.UNREACHABLE;
                    }
                    if (polled.isPresent()) {
                        log.info("got job result by polling: {}", polled.get());
                        return polled.get();
                    }
                }
                boolean lost = nacos == Liveness.RESTARTED || direct == Liveness.RESTARTED
                        || (nacos == Liveness.GONE && direct == Liveness.UNREACHABLE);
                if (lost) {
                    if (lostSince == 0) {
                        lostSince = now;
                        log.warn("executor {} looks lost (nacos={}, direct={}), grace {}", executor.podName(), nacos, direct,
                                props.executorLostGrace());
                    } else if (now - lostSince >= props.executorLostGrace().toMillis()) {
                        throw new FlowException(FailType.EXECUTOR_LOST, executor,
                                "executor " + executor.podName() + " lost (nacos=" + nacos + ", direct=" + direct + ")");
                    }
                } else if (nacos == Liveness.ALIVE || direct == Liveness.ALIVE) {
                    lostSince = 0;
                }
            }
        } finally {
            reports.remove(key);
        }
    }

    private Optional<JobReport> toReport(JobStatusView view, PodRef executor, int stage) {
        if (view == null || view.stage() != stage) {
            return Optional.empty();
        }
        if (JobStatusView.SUCCESS.equals(view.result())) {
            return Optional.of(new JobReport(view.taskId(), stage, executor.podName(), view.bootId(), true, null, null));
        }
        if (JobStatusView.FAILED.equals(view.result())) {
            return Optional.of(new JobReport(view.taskId(), stage, executor.podName(), view.bootId(), false,
                    view.failType() == null ? FailType.AGENT_ERROR : view.failType(), view.message()));
        }
        return Optional.empty();
    }

    enum Liveness { ALIVE, GONE, RESTARTED, UNREACHABLE, UNKNOWN }

    private Liveness checkNacos(PodRef executor) {
        try {
            List<Instance> instances = registrar.instances(executor.service());
            Optional<Instance> inst = instances.stream()
                    .filter(i -> executor.podName().equals(i.getMetadata().get(PodMetaKeys.POD_NAME)))
                    .findFirst();
            if (inst.isEmpty()) {
                return Liveness.GONE;
            }
            String bootId = inst.get().getMetadata().get(PodMetaKeys.BOOT_ID);
            if (executor.bootId() != null && bootId != null && !executor.bootId().equals(bootId)) {
                return Liveness.RESTARTED;
            }
            return Liveness.ALIVE;
        } catch (Exception e) {
            return Liveness.UNKNOWN;                                // Nacos 不可用：不据此判定
        }
    }

    public void unreserveQuietly(PodRef executor, String taskId) {
        try {
            Remote.call(() -> executorClient.unreserve(executor.uri(), taskId));
            log.info("executor {} unreserved", executor.podName());
        } catch (Exception e) {
            log.warn("unreserve executor {} failed (it will release itself later): {}", executor.podName(), e.getMessage());
        }
    }

    public void cancelApplyQuietly(String taskId, int stage) {
        try {
            Remote.call(() -> schedulerClient.cancelApply(taskId, stage));
        } catch (Exception e) {
            log.debug("cancel apply failed: {}", e.getMessage());
        }
    }

    /** 任务结束时清理等待项 */
    public void clear(String taskId, int stage) {
        reports.remove(key(taskId, stage));
        assignments.remove(key(taskId, stage));
    }
}
