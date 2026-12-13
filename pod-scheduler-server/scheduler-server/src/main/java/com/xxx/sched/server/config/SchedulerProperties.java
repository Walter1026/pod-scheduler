package com.xxx.sched.server.config;

import com.xxx.sched.server.pool.PoolKey;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** 方案 8.1 */
@Validated
@ConfigurationProperties(prefix = "scheduler")
public record SchedulerProperties(
        @NotBlank String instanceId,
        @NotEmpty Map<String, PoolDef> pools,
        @NotEmpty Map<Integer, String> stageRouting,
        @DefaultValue("3") int finalStage,
        @DefaultValue("60s") Duration reservationTtl,
        @DefaultValue("10s") Duration nacosFullRefresh,
        @DefaultValue("POD_POOL") String podGroup,
        @DefaultValue Dispatch dispatch,
        @DefaultValue Leader leader,
        @DefaultValue("30s") Duration managerLostGrace,
        @DefaultValue("60s") Duration managerLostSweepInterval,
        @DefaultValue("2m") Duration managerLostSweepAge,
        @DefaultValue RocketMq rocketmq,
        @DefaultValue TaskSource taskSource,
        @DefaultValue("false") boolean devEndpoints) {

    public record PoolDef(@NotBlank String service, @NotBlank String role, String resource, String algorithm) {
    }

    public record Dispatch(@DefaultValue("200ms") Duration fallbackInterval,
                           @DefaultValue("16") int feignThreads,
                           @DefaultValue("16") int receiveBatch,
                           @DefaultValue("60s") Duration receiveInvisible,
                           @DefaultValue("5s") Duration retryDelay,
                           @DefaultValue("30s") Duration suspectDuration,
                           @DefaultValue("90s") Duration applyStaleAfter) {
    }

    public record Leader(@DefaultValue("scheduler") String name,
                         @DefaultValue("15s") Duration lease,
                         @DefaultValue("5s") Duration renewInterval,
                         @DefaultValue("10s") Duration warmup,
                         @DefaultValue("scheduler-server") String serviceName) {
        /** 本地安全窗口：小于租期，留出安全余量 */
        public Duration safeWindow() {
            return lease.minus(renewInterval);
        }
    }

    public record RocketMq(@DefaultValue("localhost:8081") String endpoints,
                           @DefaultValue("TASK_SCHEDULE") String topic,
                           @DefaultValue("GID_SCHEDULER_SERVER") String consumerGroup,
                           @DefaultValue("5s") Duration awaitDuration) {
    }

    /** 业务表（方案 5.2，表名/字段名待确认，可配置） */
    public record TaskSource(@DefaultValue("biz_video_task") String table,
                             @DefaultValue("task_id") String taskIdColumn,
                             @DefaultValue("oss_path") String ossPathColumn) {
    }

    public List<PoolKey> executorPools() {
        return stageRouting.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> new PoolKey(e.getValue()))
                .distinct()
                .toList();
    }

    public List<PoolKey> allPools() {
        return pools.keySet().stream().map(PoolKey::new).toList();
    }

    public PoolKey poolForStage(int stage) {
        String pool = stageRouting.get(stage);
        return pool == null ? null : new PoolKey(pool);
    }

    public PoolDef poolDef(PoolKey key) {
        return pools.get(key.name());
    }
}
