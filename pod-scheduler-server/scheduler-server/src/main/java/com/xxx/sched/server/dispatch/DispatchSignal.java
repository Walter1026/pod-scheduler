package com.xxx.sched.server.dispatch;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** 分配循环的唤醒信号（方案 8.2）。多次 wake 自动合并 */
@Component
public class DispatchSignal {
    private final BlockingQueue<Boolean> signal = new LinkedBlockingQueue<>(1);

    public void wake() {
        signal.offer(Boolean.TRUE);                          // 已有信号时 offer 失败，自动合并
    }

    public void await(Duration fallback) throws InterruptedException {
        signal.poll(fallback.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void awaitQuietly(Duration fallback) {
        try {
            await(fallback);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
