package com.xxx.sched.server.leader;

import com.xxx.sched.server.SchedulerTestFixtures;
import com.xxx.sched.server.config.SchedulerProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LeaderElectorTest {

    private LeaderMapper leaderMapper;
    private ApplicationEventPublisher publisher;
    private List<Object> events;
    private LeaderElector elector;

    @BeforeEach
    void setUp() {
        leaderMapper = mock(LeaderMapper.class);
        publisher = mock(ApplicationEventPublisher.class);
        events = new ArrayList<>();
        doAnswer(inv -> {
            events.add(inv.getArgument(0));
            return null;
        }).when(publisher).publishEvent(any(Object.class));

        elector = new LeaderElector(leaderMapper, publisher, SchedulerTestFixtures.defaultProps());
    }

    @Test
    void tickPublishesGrantedOnceAndDoesNotRepublishOnSameEpochRenew() {
        when(leaderMapper.tryAcquireOrRenew(eq("scheduler"), eq("sched-1"), any())).thenReturn(1L);

        elector.tick();
        assertThat(elector.isLeader()).isTrue();
        assertThat(elector.epoch()).isEqualTo(1L);
        assertThat(events).containsExactly(new LeadershipGranted("sched-1", 1L));

        // Second tick with same epoch -> no new event
        elector.tick();
        assertThat(elector.isLeader()).isTrue();
        assertThat(events).hasSize(1);
    }

    @Test
    void tickStepsDownAndPublishesRevokedWhenLeaseLostOrDbThrows() {
        when(leaderMapper.tryAcquireOrRenew(eq("scheduler"), eq("sched-1"), any()))
                .thenReturn(1L)
                .thenThrow(new RuntimeException("db connection lost"))
                .thenReturn(2L)
                .thenReturn(null);

        elector.tick();
        assertThat(elector.isLeader()).isTrue();

        // DB exception -> step down
        elector.tick();
        assertThat(elector.isLeader()).isFalse();
        assertThat(events).containsExactly(
                new LeadershipGranted("sched-1", 1L),
                new LeadershipRevoked("sched-1")
        );

        // Re-acquired at epoch 2, then null returned -> revoked again
        elector.tick();
        assertThat(elector.isLeader()).isTrue();
        assertThat(elector.epoch()).isEqualTo(2L);

        elector.tick();
        assertThat(elector.isLeader()).isFalse();
        assertThat(events).containsExactly(
                new LeadershipGranted("sched-1", 1L),
                new LeadershipRevoked("sched-1"),
                new LeadershipGranted("sched-1", 2L),
                new LeadershipRevoked("sched-1")
        );
    }

    @Test
    void tickPublishesRevokedThenGrantedOnEpochChangeWhileLeader() {
        when(leaderMapper.tryAcquireOrRenew(eq("scheduler"), eq("sched-1"), any()))
                .thenReturn(3L)
                .thenReturn(4L);

        elector.tick();
        elector.tick();

        assertThat(elector.isLeader()).isTrue();
        assertThat(elector.epoch()).isEqualTo(4L);
        assertThat(events).containsExactly(
                new LeadershipGranted("sched-1", 3L),
                new LeadershipRevoked("sched-1"),
                new LeadershipGranted("sched-1", 4L)
        );
    }

    @Test
    void stopReleasesLeaseAndRevokesLeadership() {
        when(leaderMapper.tryAcquireOrRenew(eq("scheduler"), eq("sched-1"), any())).thenReturn(5L);

        elector.tick();
        elector.stop();

        assertThat(elector.isLeader()).isFalse();
        assertThat(events).containsExactly(
                new LeadershipGranted("sched-1", 5L),
                new LeadershipRevoked("sched-1")
        );
        verify(leaderMapper).release("scheduler", "sched-1");
    }

    @Test
    void isLeaderBecomesFalseWhenSafeWindowExpires() throws InterruptedException {
        SchedulerProperties base = SchedulerTestFixtures.defaultProps();
        SchedulerProperties shortWindowProps = new SchedulerProperties(
                base.instanceId(), base.pools(), base.stageRouting(), base.finalStage(),
                base.reservationTtl(), base.nacosFullRefresh(), base.podGroup(), base.dispatch(),
                new SchedulerProperties.Leader("scheduler", Duration.ofMillis(40), Duration.ofMillis(10),
                        Duration.ZERO, "scheduler-server"),
                base.managerLostGrace(), base.managerLostSweepInterval(), base.managerLostSweepAge(),
                base.rocketmq(), base.taskSource(), false);

        LeaderElector shortElector = new LeaderElector(leaderMapper, publisher, shortWindowProps);
        when(leaderMapper.tryAcquireOrRenew(eq("scheduler"), eq("sched-1"), any())).thenReturn(1L);

        shortElector.tick();
        assertThat(shortElector.isLeader()).isTrue();

        Thread.sleep(50);
        assertThat(shortElector.isLeader()).isFalse();
    }
}
