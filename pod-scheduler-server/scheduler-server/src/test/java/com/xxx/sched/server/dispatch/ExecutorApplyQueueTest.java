package com.xxx.sched.server.dispatch;

import org.junit.jupiter.api.Test;

import java.util.List;

import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_A;
import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_B;
import static org.assertj.core.api.Assertions.assertThat;

class ExecutorApplyQueueTest {

    @Test
    void maintainsFifoOrderAndDuplicateOfferRefreshesWithoutReordering() throws InterruptedException {
        ExecutorApplyQueue queue = new ExecutorApplyQueue();
        ExecutorApply a1 = queue.offer(ALGO_A, "t1", 1, "mgr-1", "http://10.0.0.1:8080");
        ExecutorApply a2 = queue.offer(ALGO_A, "t2", 1, "mgr-2", "http://10.0.0.2:8080");
        ExecutorApply a3 = queue.offer(ALGO_A, "t3", 1, "mgr-3", "http://10.0.0.3:8080");

        long firstSeen = a1.lastSeenMillis();
        Thread.sleep(15);

        ExecutorApply refreshed = queue.offer(ALGO_A, "t1", 1, "mgr-1-new", "http://10.0.0.9:8080");

        assertThat(refreshed).isSameAs(a1);
        assertThat(a1.managerPod()).isEqualTo("mgr-1-new");
        assertThat(a1.managerAddr()).isEqualTo("http://10.0.0.9:8080");
        assertThat(a1.lastSeenMillis()).isGreaterThan(firstSeen);

        assertThat(queue.waiting(ALGO_A)).containsExactly(a1, a2, a3);
        assertThat(queue.size(ALGO_A)).isEqualTo(3);
    }

    @Test
    void markDispatchingHidesEntryAndMarkWaitingRestoresOriginalPosition() {
        ExecutorApplyQueue queue = new ExecutorApplyQueue();
        ExecutorApply a1 = queue.offer(ALGO_A, "t1", 1, "mgr-1", "http://10.0.0.1:8080");
        ExecutorApply a2 = queue.offer(ALGO_A, "t2", 1, "mgr-2", "http://10.0.0.2:8080");
        ExecutorApply a3 = queue.offer(ALGO_A, "t3", 1, "mgr-3", "http://10.0.0.3:8080");

        queue.markDispatching(a2);
        assertThat(queue.waiting(ALGO_A)).containsExactly(a1, a3);
        assertThat(queue.all(ALGO_A)).containsExactly(a1, a2, a3);

        queue.markWaiting(a2);
        assertThat(queue.waiting(ALGO_A)).containsExactly(a1, a2, a3);
    }

    @Test
    void cancelRemovesOnlyWaitingEntries() {
        ExecutorApplyQueue queue = new ExecutorApplyQueue();
        ExecutorApply a1 = queue.offer(ALGO_A, "t1", 1, "mgr-1", "http://10.0.0.1:8080");
        ExecutorApply a2 = queue.offer(ALGO_B, "t2", 2, "mgr-2", "http://10.0.0.2:8080");
        queue.markDispatching(a2);

        assertThat(queue.cancel("t1", 1)).isTrue();
        assertThat(queue.waiting(ALGO_A)).isEmpty();
        assertThat(queue.cancel("t1", 1)).isFalse();

        // DISPATCHING apply must not be cancelled
        assertThat(queue.cancel("t2", 2)).isFalse();
        assertThat(queue.size(ALGO_B)).isEqualTo(1);

        queue.remove(a2);
        assertThat(queue.size(ALGO_B)).isZero();

        queue.offer(ALGO_A, "t3", 1, "mgr-3", "http://10.0.0.3:8080");
        queue.clear();
        assertThat(queue.all(ALGO_A)).isEqualTo(List.of());
    }
}
