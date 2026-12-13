package com.xxx.algomock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 算法容器模拟（方案 9.5）。常驻服务；单个任务失败时进程不退出。
 * <p>
 * 故障注入（taskId 中包含以下标记，ALGO 为本算法名大写，如 ALGO-A / ALGO-B）：
 * <ul>
 *     <li>{@code FAIL-ALGO-B}：处理到一半返回 FAILED</li>
 *     <li>{@code STALL-ALGO-B}：progress 停止变化（触发 ALGO_STALLED）</li>
 *     <li>{@code SLOW-ALGO-B}：一直在推进但极慢（触发 ALGO_TIMEOUT）</li>
 *     <li>{@code CRASH-ALGO-B}：进程退出（触发 ALGO_CRASHED）</li>
 * </ul>
 */
@SpringBootApplication
public class AlgoMockApplication {
    public static void main(String[] args) {
        SpringApplication.run(AlgoMockApplication.class, args);
    }
}
