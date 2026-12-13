package com.xxx.agent.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.api.model.PodState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class StateFileStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void roundTripPreservesAllFieldsAndLeavesNoTmpFile() {
        Path file = tempDir.resolve("nested/state.json");
        StateFileStore store = new StateFileStore(file, new ObjectMapper());

        assertThat(store.read()).isEmpty();

        PodStateSnapshot snap = new PodStateSnapshot(
                PodState.RUNNING, "task-42", 2, "mgr-1", "http://10.0.0.1:8080",
                null, null, 1700000000123L, 1700000099999L, true, 77L, "boot-xyz");
        store.write(snap);

        Optional<PodStateSnapshot> loaded = store.read();
        assertThat(loaded).contains(snap);
        assertThat(Files.exists(file.resolveSibling("state.json.tmp"))).isFalse();

        // Overwrite with new snapshot
        PodStateSnapshot updated = snap.toFailed("ALGO_STALLED", "no progress");
        store.write(updated);
        assertThat(store.read()).contains(updated);
    }

    @Test
    void corruptedFileReturnsEmpty() throws IOException {
        Path file = tempDir.resolve("corrupt.json");
        Files.writeString(file, "{not valid json");
        StateFileStore store = new StateFileStore(file, new ObjectMapper());

        assertThat(store.read()).isEmpty();
    }
}
