package com.xxx.agent.api.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PodModelTest {

    @Test
    void podStateBusyIsFalseOnlyForIdle() {
        assertThat(PodState.IDLE.busy()).isFalse();
        assertThat(PodState.RESERVED.busy()).isTrue();
        assertThat(PodState.RUNNING.busy()).isTrue();
        assertThat(PodState.FAILED.busy()).isTrue();
        assertThat(PodState.DRAINED.busy()).isTrue();
    }

    @Test
    void podRoleLabelRoundTrip() {
        assertThat(PodRole.fromLabel("manager")).isEqualTo(PodRole.MANAGER);
        assertThat(PodRole.fromLabel("EXECUTOR")).isEqualTo(PodRole.EXECUTOR);
        assertThat(PodRole.fromLabel("  ")).isNull();
        assertThat(PodRole.fromLabel(null)).isNull();
        assertThat(PodRole.MANAGER.label()).isEqualTo("manager");
        assertThat(PodRole.EXECUTOR.label()).isEqualTo("executor");
    }

    @Test
    void resourceTypeLabelRoundTrip() {
        assertThat(ResourceType.fromLabel("cpu")).isEqualTo(ResourceType.CPU);
        assertThat(ResourceType.fromLabel("cpu-gpu")).isEqualTo(ResourceType.CPU_GPU);
        assertThat(ResourceType.fromLabel("  ")).isNull();
        assertThat(ResourceType.fromLabel(null)).isNull();
        assertThat(ResourceType.CPU.label()).isEqualTo("cpu");
        assertThat(ResourceType.CPU_GPU.label()).isEqualTo("cpu-gpu");
        assertThatThrownBy(() -> ResourceType.fromLabel("unknown"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
