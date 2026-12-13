package com.xxx.algomock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AlgoControllerTest {

    @TempDir
    Path tempDir;

    @Test
    void healthRespectsStartupDelayAndStatusReturns404ForUnknownTask() {
        AlgoController starting = new AlgoController("algo-a", 0.05, 0, tempDir.toString(), 60_000);
        ResponseEntity<Map<String, String>> startingHealth = starting.health();
        assertThat(startingHealth.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(startingHealth.getBody()).containsEntry("status", "STARTING");

        AlgoController ready = new AlgoController("algo-a", 0.05, 0, tempDir.toString(), 0);
        ResponseEntity<Map<String, String>> upHealth = ready.health();
        assertThat(upHealth.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(upHealth.getBody()).containsEntry("status", "UP").containsEntry("algorithm", "algo-a");

        assertThat(ready.status("unknown-task").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void runFailsImmediatelyWhenInputSuccessMarkerIsMissing() throws Exception {
        AlgoController controller = new AlgoController("algo-a", 0.05, 0, tempDir.toString(), 0);
        Path inputDir = tempDir.resolve("t-no-marker/input");
        Path outputDir = tempDir.resolve("t-no-marker/algo-a-output");
        Files.createDirectories(inputDir);

        ResponseEntity<Map<String, String>> accepted = controller.run(
                new RunRequest("t-no-marker", 1, inputDir.toString(), outputDir.toString(), 1024, Map.of()));
        assertThat(accepted.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        StatusView finalView = awaitTerminal(controller, "t-no-marker", 2000);
        assertThat(finalView.state()).isEqualTo("FAILED");
        assertThat(finalView.message()).contains("input not ready");
    }

    @Test
    void runSucceedsWritesOutputAndSuccessMarkerAndDuplicateRunIsIdempotent() throws Exception {
        AlgoController controller = new AlgoController("algo-a", 0.05, 0, tempDir.toString(), 0);
        Path inputDir = tempDir.resolve("t-ok/input");
        Path outputDir = tempDir.resolve("t-ok/algo-a-output");
        Files.createDirectories(inputDir);
        Files.writeString(inputDir.resolve("video.mp4"), "dummy-bytes");
        Files.writeString(inputDir.resolve("_SUCCESS"), "11");

        RunRequest req = new RunRequest("t-ok", 1, inputDir.toString(), outputDir.toString(), 11, Map.of());
        assertThat(controller.run(req).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        // Duplicate /run while RUNNING returns 202 idempotently
        assertThat(controller.run(req).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        StatusView finalView = awaitTerminal(controller, "t-ok", 3000);
        assertThat(finalView.state()).isEqualTo("SUCCEEDED");
        assertThat(finalView.progress()).isEqualTo(1.0);
        assertThat(Files.exists(outputDir.resolve("_SUCCESS"))).isTrue();
        assertThat(Files.readString(outputDir.resolve("result.txt")))
                .contains("algorithm=algo-a")
                .contains("stage=1")
                .contains("video.mp4");
        assertThat(Files.exists(tempDir.resolve("t-ok/logs/algo-a.log"))).isTrue();
    }

    @Test
    void runWithFailMarkerInTaskIdTransitionsToFailed() throws Exception {
        AlgoController controller = new AlgoController("algo-a", 0.05, 0, tempDir.toString(), 0);
        String taskId = "task-FAIL-ALGO-A-1";
        Path inputDir = tempDir.resolve(taskId + "/input");
        Path outputDir = tempDir.resolve(taskId + "/algo-a-output");
        Files.createDirectories(inputDir);
        Files.writeString(inputDir.resolve("_SUCCESS"), "1");

        controller.run(new RunRequest(taskId, 1, inputDir.toString(), outputDir.toString(), 100, Map.of()));

        StatusView finalView = awaitTerminal(controller, taskId, 3000);
        assertThat(finalView.state()).isEqualTo("FAILED");
        assertThat(finalView.message()).contains("simulated algorithm failure");
    }

    private static StatusView awaitTerminal(AlgoController controller, String taskId, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            ResponseEntity<StatusView> resp = controller.status(taskId);
            if (resp.getStatusCode().is2xxSuccessful() && resp.getBody() != null
                    && !"RUNNING".equals(resp.getBody().state())) {
                return resp.getBody();
            }
            Thread.sleep(20);
        }
        return controller.status(taskId).getBody();
    }
}
