package com.xxx.sched.server.pool;

import com.xxx.agent.api.model.PodState;
import com.xxx.sched.server.SchedulerTestFixtures;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_A;
import static com.xxx.sched.server.SchedulerTestFixtures.ALGO_B;
import static com.xxx.sched.server.SchedulerTestFixtures.busyPod;
import static com.xxx.sched.server.SchedulerTestFixtures.idlePod;
import static org.assertj.core.api.Assertions.assertThat;

class PodPoolTest {

    @Test
    void reservePicksOldestIdleByStateSinceAndPreventsDoubleReservation() {
        PodPool pool = new PodPool(SchedulerTestFixtures.defaultProps());
        pool.replace(ALGO_A, List.of(
                idlePod(ALGO_A, "pod-newer", 3000L),
                idlePod(ALGO_A, "pod-oldest", 1000L),
                idlePod(ALGO_A, "pod-tie-b", 2000L),
                idlePod(ALGO_A, "pod-tie-a", 2000L),
                busyPod(ALGO_A, "pod-running", PodState.RUNNING, "t0", "b0", 500L)
        ));

        assertThat(pool.idleCount(ALGO_A)).isEqualTo(4);

        Optional<PodView> first = pool.reserve(ALGO_A, "t1");
        Optional<PodView> second = pool.reserve(ALGO_A, "t2");
        Optional<PodView> third = pool.reserve(ALGO_A, "t3");
        Optional<PodView> fourth = pool.reserve(ALGO_A, "t4");
        Optional<PodView> fifth = pool.reserve(ALGO_A, "t5");

        assertThat(first).map(PodView::podName).contains("pod-oldest");
        assertThat(second).map(PodView::podName).contains("pod-tie-a");
        assertThat(third).map(PodView::podName).contains("pod-tie-b");
        assertThat(fourth).map(PodView::podName).contains("pod-newer");
        assertThat(fifth).isEmpty();
        assertThat(pool.idleCount(ALGO_A)).isZero();
        assertThat(pool.isReserved("pod-oldest")).isTrue();
    }

    @Test
    void replaceClearsReservationWhenPodBecomesBusyOrDisappearsButKeepsStillIdleAndOtherPools() {
        PodPool pool = new PodPool(SchedulerTestFixtures.defaultProps());
        pool.replace(ALGO_A, List.of(
                idlePod(ALGO_A, "a-busy", 100L),
                idlePod(ALGO_A, "a-gone", 200L),
                idlePod(ALGO_A, "a-still-idle", 300L)
        ));
        pool.replace(ALGO_B, List.of(idlePod(ALGO_B, "b-1", 100L)));

        assertThat(pool.reserve(ALGO_A, "t1")).map(PodView::podName).contains("a-busy");
        assertThat(pool.reserve(ALGO_A, "t2")).map(PodView::podName).contains("a-gone");
        assertThat(pool.reserve(ALGO_A, "t3")).map(PodView::podName).contains("a-still-idle");
        assertThat(pool.reserve(ALGO_B, "t4")).map(PodView::podName).contains("b-1");

        // Next Nacos snapshot for ALGO_A: a-busy is now RUNNING, a-gone vanished, a-still-idle is still IDLE
        pool.replace(ALGO_A, List.of(
                busyPod(ALGO_A, "a-busy", PodState.RUNNING, "t1", "boot-a", 400L),
                idlePod(ALGO_A, "a-still-idle", 300L)
        ));

        assertThat(pool.isReserved("a-busy")).isFalse();
        assertThat(pool.isReserved("a-gone")).isFalse();
        assertThat(pool.isReserved("a-still-idle")).isTrue();
        assertThat(pool.isReserved("b-1")).isTrue();
    }

    @Test
    void reservationExpiresAfterTtl() throws InterruptedException {
        PodPool pool = new PodPool(SchedulerTestFixtures.props(
                Duration.ofMillis(40), Duration.ofSeconds(90), Duration.ofSeconds(30), Duration.ofSeconds(10)));
        pool.replace(ALGO_A, List.of(idlePod(ALGO_A, "pod-1", 100L)));

        assertThat(pool.reserve(ALGO_A, "t1")).map(PodView::podName).contains("pod-1");
        assertThat(pool.reserve(ALGO_A, "t2")).isEmpty();
        assertThat(pool.isReserved("pod-1")).isTrue();

        Thread.sleep(60);

        assertThat(pool.isReserved("pod-1")).isFalse();
        assertThat(pool.reservations()).isEmpty();
        assertThat(pool.idleCount(ALGO_A)).isEqualTo(1);
        assertThat(pool.reserve(ALGO_A, "t2")).map(PodView::podName).contains("pod-1");
    }

    @Test
    void suspectSkipsPodUntilExpiryAndClearReservationsClearsBoth() throws InterruptedException {
        PodPool pool = new PodPool(SchedulerTestFixtures.defaultProps());
        pool.replace(ALGO_A, List.of(
                idlePod(ALGO_A, "pod-1", 100L),
                idlePod(ALGO_A, "pod-2", 200L)
        ));

        pool.markSuspect("pod-1", Duration.ofMillis(50));
        assertThat(pool.idleCount(ALGO_A)).isEqualTo(1);
        assertThat(pool.reserve(ALGO_A, "t1")).map(PodView::podName).contains("pod-2");
        assertThat(pool.reserve(ALGO_A, "t2")).isEmpty();

        Thread.sleep(70);

        assertThat(pool.idleCount(ALGO_A)).isEqualTo(1);
        assertThat(pool.reserve(ALGO_A, "t2")).map(PodView::podName).contains("pod-1");

        pool.markSuspect("pod-2", Duration.ofSeconds(30));
        pool.clearReservations();
        assertThat(pool.idleCount(ALGO_A)).isEqualTo(2);
        assertThat(pool.reservations()).isEmpty();
    }

    @Test
    void countByStateCountsSchedulerReservedIdlePodsAsReserved() {
        PodPool pool = new PodPool(SchedulerTestFixtures.defaultProps());
        pool.replace(ALGO_A, List.of(
                idlePod(ALGO_A, "p-idle-1", 100L),
                idlePod(ALGO_A, "p-idle-2", 200L),
                busyPod(ALGO_A, "p-agent-res", PodState.RESERVED, "t1", "b1", 300L),
                busyPod(ALGO_A, "p-run", PodState.RUNNING, "t2", "b2", 400L),
                busyPod(ALGO_A, "p-fail", PodState.FAILED, "t3", "b3", 500L),
                busyPod(ALGO_A, "p-drain", PodState.DRAINED, null, "b4", 600L)
        ));

        pool.reserve(ALGO_A, "t9");

        Map<String, Integer> counts = pool.countByState(ALGO_A);
        assertThat(counts)
                .containsEntry("IDLE", 1)
                .containsEntry("RESERVED", 2) // 1 scheduler-reserved + 1 agent-reserved
                .containsEntry("RUNNING", 1)
                .containsEntry("FAILED", 1)
                .containsEntry("DRAINED", 1);
        assertThat(pool.count(ALGO_A, PodState.RESERVED)).isEqualTo(2);
    }

    @Test
    void isFreshReflectsLastReplaceTimestamp() throws InterruptedException {
        PodPool pool = new PodPool(SchedulerTestFixtures.defaultProps());
        assertThat(pool.isFresh(PoolKey.MANAGER, Duration.ofSeconds(10))).isFalse();

        pool.replace(PoolKey.MANAGER, List.of());
        assertThat(pool.isFresh(PoolKey.MANAGER, Duration.ofSeconds(10))).isTrue();

        Thread.sleep(30);
        assertThat(pool.isFresh(PoolKey.MANAGER, Duration.ofMillis(10))).isFalse();
    }
}
