package com.xxx.agent.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties(prefix = "agent")
public record AgentProperties(
        @DefaultValue("/agent-state/state.json") String stateFile,
        @DefaultValue("/data/tasks") String dataRoot,
        @DefaultValue("3") int finalStage,
        /* stage -> 该阶段运行的算法（决定输入/输出目录名） */
        @DefaultValue Map<Integer, String> stageAlgorithms,
        @DefaultValue("task-manager-agent") String managerService,
        @DefaultValue("POD_POOL") String podGroup,
        @DefaultValue("10s") Duration republishInterval,
        @DefaultValue Manager manager,
        @DefaultValue Executor executor,
        @DefaultValue Algorithm algorithm,
        @DefaultValue Oss oss,
        @DefaultValue Map<String, AlgoTimeout> algorithmTimeout) {

    public record Manager(@DefaultValue("30s") Duration applyResendInterval,
                          @DefaultValue("3s") Duration retryDelay,
                          @DefaultValue("30s") Duration executorLostGrace,
                          @DefaultValue("30s") Duration jobPollInterval,
                          @DefaultValue("5s") Duration lostCheckInterval,
                          @DefaultValue("2h") Duration defaultPrepareTimeout) {
    }

    public record Executor(@DefaultValue("5s") Duration statusPollInterval,
                           @DefaultValue("3") int crashThreshold,
                           @DefaultValue("30s") Duration reservedCheckInterval,
                           @DefaultValue("10m") Duration reservedGraceAfterDeadline,
                           @DefaultValue("5") int stageUpdateRetries,
                           @DefaultValue("2s") Duration stageUpdateBackoff) {
    }

    public record Algorithm(@DefaultValue("http://localhost:9000") String baseUrl,
                            @DefaultValue("2s") Duration healthPollInterval,
                            @DefaultValue("2s") Duration connectTimeout,
                            @DefaultValue("10s") Duration readTimeout) {
    }

    /** OSS（S3 协议，兼容阿里云 OSS / MinIO） */
    public record Oss(String endpoint,
                      @DefaultValue("us-east-1") String region,
                      String accessKey,
                      String secretKey,
                      @DefaultValue("true") boolean pathStyle,
                      @DefaultValue("5m") Duration baseTimeout,
                      @DefaultValue("20MB") DataSize minBandwidthPerSecond) {

        /** 下载时限 = base + 大小 / 最低带宽 */
        public Duration downloadTimeout(long sizeBytes) {
            long bw = Math.max(1, minBandwidthPerSecond.toBytes());
            return baseTimeout.plusMillis(Math.max(0, sizeBytes) * 1000 / bw);
        }
    }

    /** timeout = min(max, base + sizeGB × perGb × factor)（方案 9.4） */
    public record AlgoTimeout(@DefaultValue("10m") Duration base,
                              @DefaultValue("4m") Duration perGb,
                              @DefaultValue("3.0") double factor,
                              @DefaultValue("12h") Duration max,
                              @DefaultValue("30m") Duration stall) {

        public Duration timeoutFor(long sizeBytes) {
            double sizeGb = Math.max(0, sizeBytes) / (1024.0 * 1024 * 1024);
            long extraMs = (long) (sizeGb * perGb.toMillis() * factor);
            Duration t = base.plusMillis(extraMs);
            return t.compareTo(max) > 0 ? max : t;
        }
    }

    public AlgoTimeout timeoutOf(String algorithm) {
        AlgoTimeout t = algorithmTimeout == null ? null : algorithmTimeout.get(algorithm);
        return t != null ? t : new AlgoTimeout(Duration.ofMinutes(10), Duration.ofMinutes(4), 3.0, Duration.ofHours(12), Duration.ofMinutes(30));
    }

    public String algorithmOfStage(int stage) {
        String a = stageAlgorithms == null ? null : stageAlgorithms.get(stage);
        if (a != null) {
            return a;
        }
        return stage == 1 ? "algo-a" : "algo-b";
    }
}
