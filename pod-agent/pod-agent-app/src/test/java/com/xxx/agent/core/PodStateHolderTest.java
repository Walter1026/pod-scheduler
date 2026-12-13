package com.xxx.agent.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.api.dto.AssignResult;
import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.api.dto.ReserveRequest;
import com.xxx.agent.api.model.PodMetaKeys;
import com.xxx.agent.api.model.PodState;
import com.xxx.agent.config.BootInfo;
import com.xxx.sched.api.dto.FailType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class PodStateHolderTest {

    @TempDir
    Path tempDir;

    private StateFileStore stateFile;
    private NacosRegistrar registrar;
    private BootInfo bootInfo;

    @BeforeEach
    void setUp() {
        stateFile = new StateFileStore(tempDir.resolve("state.json"), new ObjectMapper());
        registrar = mock(NacosRegistrar.class);
        bootInfo = new BootInfo();
    }

    private PodStateHolder managerHolder() {
        PodStateHolder h = new PodStateHolder(stateFile, registrar, AgentTestFixtures.managerPod(), bootInfo);
        h.registerNow();
        return h;
    }

    private PodStateHolder executorHolder() {
        PodStateHolder h = new PodStateHolder(stateFile, registrar, AgentTestFixtures.executorPod(), bootInfo);
        h.registerNow();
        return h;
    }

    private static ReserveRequest reserveReq(String taskId, int stage, long deadline) {
        return new ReserveRequest(taskId, stage, "mgr-1", "http://10.0.0.10:8080", deadline);
    }

    private static JobRequest jobReq(String taskId, int stage) {
        return new JobRequest(taskId, stage, "mgr-1", "http://10.0.0.10:8080", "/in", "/out", 1024L);
    }

    @Test
    void unregisteredAgentRejectsAssignAndReserveWith409() {
        PodStateHolder mgr = new PodStateHolder(stateFile, registrar, AgentTestFixtures.managerPod(), bootInfo);
        assertThatThrownBy(() -> mgr.tryAssign("t1", () -> true, () -> {
        })).isInstanceOf(PodBusyStateException.class);

        PodStateHolder exec = new PodStateHolder(stateFile, registrar, AgentTestFixtures.executorPod(), bootInfo);
        assertThatThrownBy(() -> exec.reserve(reserveReq("t1", 1, 1000L)))
                .isInstanceOf(PodBusyStateException.class);
    }

    @Test
    void managerTryAssignTransitionsToRunningAndRejectsSecondTaskWith409() {
        PodStateHolder holder = managerHolder();
        AtomicBoolean rolledBack = new AtomicBoolean();

        AssignResult result = holder.tryAssign("t1", () -> true, () -> rolledBack.set(true));

        assertThat(result).isEqualTo(AssignResult.ACCEPTED);
        assertThat(rolledBack).isFalse();
        assertThat(holder.current().state()).isEqualTo(PodState.RUNNING);
        assertThat(holder.current().taskId()).isEqualTo("t1");
        assertThat(stateFile.read()).map(PodStateSnapshot::state).contains(PodState.RUNNING);

        // Second assign while RUNNING -> 409
        assertThatThrownBy(() -> holder.tryAssign("t2", () -> true, () -> {
        })).isInstanceOf(PodBusyStateException.class);

        holder.toIdle("t1");
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);
        assertThat(holder.current().taskId()).isNull();
    }

    @Test
    void managerTryAssignReturnsTaskNotWaitingWhenClaimFails() {
        PodStateHolder holder = managerHolder();
        AtomicBoolean rolledBack = new AtomicBoolean();

        AssignResult result = holder.tryAssign("t1", () -> false, () -> rolledBack.set(true));

        assertThat(result).isEqualTo(AssignResult.TASK_NOT_WAITING);
        assertThat(rolledBack).isFalse();
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);
    }

    @Test
    void managerTryAssignRollsBackStateAndCallsClaimRollbackOnStrictPublishFailure() {
        PodStateHolder holder = managerHolder();
        doThrow(new IllegalStateException("nacos down")).when(registrar).publish(anyMap());
        AtomicBoolean rolledBack = new AtomicBoolean();

        assertThatThrownBy(() -> holder.tryAssign("t1", () -> true, () -> rolledBack.set(true)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("nacos down");

        assertThat(rolledBack).isTrue();
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);
        assertThat(holder.current().taskId()).isNull();
        assertThat(stateFile.read()).map(PodStateSnapshot::state).contains(PodState.IDLE);
    }

    @Test
    void executorReserveAndToRunningAreIdempotentAndRejectConflictingTasksWith409() {
        PodStateHolder holder = executorHolder();

        // IDLE -> RESERVED
        holder.reserve(reserveReq("t1", 1, 1000L));
        assertThat(holder.current().state()).isEqualTo(PodState.RESERVED);
        assertThat(holder.current().prepareDeadlineEpochMs()).isEqualTo(1000L);

        // Idempotent reserve with same deadline -> no extra publish
        holder.reserve(reserveReq("t1", 1, 1000L));
        verify(registrar, times(2)).publish(anyMap()); // registerNow + first reserve

        // Idempotent reserve with updated deadline -> updates deadline & publishes
        holder.reserve(reserveReq("t1", 1, 2000L));
        assertThat(holder.current().prepareDeadlineEpochMs()).isEqualTo(2000L);
        verify(registrar, times(3)).publish(anyMap());

        // Different task reserve -> 409
        assertThatThrownBy(() -> holder.reserve(reserveReq("t2", 1, 3000L)))
                .isInstanceOf(PodBusyStateException.class);

        // Wrong task dispatch -> 409
        assertThatThrownBy(() -> holder.toRunning(jobReq("t2", 1)))
                .isInstanceOf(PodBusyStateException.class);

        // RESERVED -> RUNNING (first call returns true)
        assertThat(holder.toRunning(jobReq("t1", 1))).isTrue();
        assertThat(holder.current().state()).isEqualTo(PodState.RUNNING);

        // Duplicate dispatch same taskId+stage -> idempotent, returns false
        assertThat(holder.toRunning(jobReq("t1", 1))).isFalse();

        // Dispatch different stage while RUNNING -> 409
        assertThatThrownBy(() -> holder.toRunning(jobReq("t1", 2)))
                .isInstanceOf(PodBusyStateException.class);

        // Reserve while RUNNING -> 409
        assertThatThrownBy(() -> holder.reserve(reserveReq("t1", 1, 4000L)))
                .isInstanceOf(PodBusyStateException.class);
    }

    @Test
    void executorUnreserveOnlyMatchesReservedTaskAndToRunningFailsWhenIdle() {
        PodStateHolder holder = executorHolder();

        assertThatThrownBy(() -> holder.toRunning(jobReq("t1", 1)))
                .isInstanceOf(PodBusyStateException.class);

        holder.reserve(reserveReq("t1", 1, 1000L));
        assertThat(holder.unreserve("other")).isFalse();
        assertThat(holder.current().state()).isEqualTo(PodState.RESERVED);

        assertThat(holder.unreserve("t1")).isTrue();
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);
    }

    @Test
    void drainTransitionsIdleImmediatelyRunningAfterToIdleAndKeepsFailed() {
        // IDLE -> DRAINED immediately
        PodStateHolder idlePod = executorHolder();
        idlePod.drain();
        assertThat(idlePod.current().state()).isEqualTo(PodState.DRAINED);
        assertThat(idlePod.current().draining()).isTrue();
        assertThatThrownBy(() -> idlePod.reserve(reserveReq("t1", 1, 1000L)))
                .isInstanceOf(PodBusyStateException.class);

        // RUNNING -> drain stays RUNNING -> toIdle becomes DRAINED
        PodStateHolder runningPod = executorHolder();
        runningPod.reserve(reserveReq("t1", 1, 1000L));
        runningPod.toRunning(jobReq("t1", 1));
        runningPod.drain();
        assertThat(runningPod.current().state()).isEqualTo(PodState.RUNNING);
        assertThat(runningPod.current().draining()).isTrue();
        runningPod.toIdle("t1");
        assertThat(runningPod.current().state()).isEqualTo(PodState.DRAINED);

        // RUNNING + drain -> toFailed stays FAILED (not DRAINED)
        PodStateHolder failingPod = executorHolder();
        failingPod.reserve(reserveReq("t2", 1, 1000L));
        failingPod.toRunning(jobReq("t2", 1));
        failingPod.drain();
        failingPod.toFailed("t2", FailType.ALGO_FAILED, "boom");
        assertThat(failingPod.current().state()).isEqualTo(PodState.FAILED);

        // FAILED -> drain stays FAILED, toIdle does not revert FAILED
        failingPod.drain();
        failingPod.toIdle("t2");
        assertThat(failingPod.current().state()).isEqualTo(PodState.FAILED);
    }

    @Test
    void nonStrictPublishFailureSetsDirtyAndRepublishIfDirtyRetries() {
        PodStateHolder holder = executorHolder();
        holder.reserve(reserveReq("t1", 1, 1000L));
        holder.toRunning(jobReq("t1", 1));

        // Fail publish on toIdle (non-strict): local state still transitions to IDLE
        doThrow(new IllegalStateException("nacos glitch")).when(registrar).publish(anyMap());
        holder.toIdle("t1");
        assertThat(holder.current().state()).isEqualTo(PodState.IDLE);

        // Subsequent republish succeeds and clears dirty flag
        doNothing().when(registrar).publish(anyMap());
        holder.republishIfDirty();
        holder.republishIfDirty(); // second call should be no-op since dirty is cleared

        // 1 registerNow + 1 reserve + 1 toRunning + 1 failed toIdle + 1 republish = 5
        verify(registrar, times(5)).publish(anyMap());
    }

    @Test
    void metadataContainsExpectedKeysAndBusyFlag() {
        PodStateHolder holder = executorHolder();
        Map<String, String> idleMeta = holder.metadata(holder.current());
        assertThat(idleMeta)
                .containsEntry(PodMetaKeys.POD_NAME, "exec-a-1")
                .containsEntry(PodMetaKeys.ROLE, "executor")
                .containsEntry(PodMetaKeys.RESOURCE, "cpu")
                .containsEntry(PodMetaKeys.ALGORITHM, "algo-a")
                .containsEntry(PodMetaKeys.BUSY, "false")
                .containsEntry(PodMetaKeys.STATE, "IDLE");

        holder.reserve(reserveReq("t1", 1, 1000L));
        Map<String, String> resMeta = holder.metadata(holder.current());
        assertThat(resMeta)
                .containsEntry(PodMetaKeys.BUSY, "true")
                .containsEntry(PodMetaKeys.STATE, "RESERVED")
                .containsEntry(PodMetaKeys.TASK_ID, "t1")
                .containsEntry(PodMetaKeys.STAGE, "1");
    }
}
