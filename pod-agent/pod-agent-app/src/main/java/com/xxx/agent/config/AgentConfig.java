package com.xxx.agent.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

@Configuration
public class AgentConfig {

    /** manager 任务流程线程（一个 manager 同一时刻只跑一个任务，留余量给收尾） */
    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService flowExecutor() {
        return Executors.newFixedThreadPool(2, named("task-flow"));
    }

    /** OSS 加载线程（与申请执行 Pod 并行） */
    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService ossExecutor() {
        return Executors.newFixedThreadPool(2, named("oss-loader"));
    }

    /** executor 执行 / 监控算法的线程 */
    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService jobExecutor() {
        return Executors.newFixedThreadPool(2, named("job-runner"));
    }

    @Bean(destroyMethod = "shutdownNow")
    public ScheduledExecutorService agentScheduler() {
        return Executors.newScheduledThreadPool(2, named("agent-timer"));
    }

    @Bean
    @Lazy
    public S3Client s3Client(AgentProperties props) {
        AgentProperties.Oss oss = props.oss();
        var builder = S3Client.builder()
                .region(Region.of(oss.region()))
                .httpClientBuilder(UrlConnectionHttpClient.builder()
                        .connectionTimeout(Duration.ofSeconds(5))
                        .socketTimeout(Duration.ofMinutes(2)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(oss.pathStyle()).build())
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        nullToEmpty(oss.accessKey()), nullToEmpty(oss.secretKey()))));
        if (oss.endpoint() != null && !oss.endpoint().isBlank()) {
            builder.endpointOverride(URI.create(oss.endpoint()));
        }
        return builder.build();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private static java.util.concurrent.ThreadFactory named(String prefix) {
        AtomicInteger seq = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }
}
