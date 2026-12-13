package com.xxx.algomock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

@RestController
public class AlgoController {
    private static final Logger log = LoggerFactory.getLogger(AlgoController.class);

    private final String algoName;
    private final double baseSeconds;
    private final double secondsPerMb;
    private final String dataRoot;
    private final long startupDelayMs;
    private final long startedAt = System.currentTimeMillis();
    private final Map<String, Job> jobs = new ConcurrentHashMap<>();

    public AlgoController(@Value("${algo.name:algo-a}") String algoName,
                          @Value("${algo.base-seconds:8}") double baseSeconds,
                          @Value("${algo.seconds-per-mb:1}") double secondsPerMb,
                          @Value("${algo.data-root:/data/tasks}") String dataRoot,
                          @Value("${algo.startup-delay-ms:0}") long startupDelayMs) {
        this.algoName = algoName;
        this.baseSeconds = baseSeconds;
        this.secondsPerMb = secondsPerMb;
        this.dataRoot = dataRoot;
        this.startupDelayMs = startupDelayMs;
    }

    static final class Job {
        final RunRequest req;
        volatile String state = "RUNNING";
        volatile double progress;
        volatile long frames;
        volatile String message;

        Job(RunRequest req) {
            this.req = req;
        }

        StatusView view() {
            return new StatusView(req.taskId(), state, progress, frames, message);
        }
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        if (System.currentTimeMillis() - startedAt < startupDelayMs) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("status", "STARTING"));
        }
        return ResponseEntity.ok(Map.of("status", "UP", "algorithm", algoName));
    }

    @PostMapping("/run")
    public ResponseEntity<Map<String, String>> run(@RequestBody RunRequest req) {
        Job existing = jobs.get(req.taskId());
        if (existing != null && "RUNNING".equals(existing.state)) {
            return ResponseEntity.accepted().body(Map.of("taskId", req.taskId(), "state", "RUNNING"));
        }
        Job job = new Job(req);
        jobs.put(req.taskId(), job);
        Thread t = new Thread(() -> process(job), "algo-" + req.taskId());
        t.setDaemon(true);
        t.start();
        return ResponseEntity.accepted().body(Map.of("taskId", req.taskId(), "state", "RUNNING"));
    }

    @GetMapping("/status/{taskId}")
    public ResponseEntity<StatusView> status(@PathVariable("taskId") String taskId) {
        Job job = jobs.get(taskId);
        return job == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(job.view());
    }

    private void process(Job job) {
        RunRequest req = job.req;
        String marker = algoName.toUpperCase(Locale.ROOT);
        String taskUpper = req.taskId().toUpperCase(Locale.ROOT);
        Path logFile = Path.of(dataRoot, req.taskId(), "logs", algoName + ".log");
        try {
            logLine(logFile, "start stage=" + req.stage() + " input=" + req.inputDir() + " output=" + req.outputDir());
            Path input = Path.of(req.inputDir());
            if (!Files.exists(input.resolve("_SUCCESS"))) {
                fail(job, logFile, "input not ready: " + input);
                return;
            }
            double sizeMb = Math.max(req.inputSizeBytes(), 1) / (1024.0 * 1024.0);
            long totalMs = (long) ((baseSeconds + sizeMb * secondsPerMb) * 1000);
            long totalFrames = Math.max(100, (long) (sizeMb * 30));
            log.info("[{}] processing {} ({} MB), expected {} ms", algoName, req.taskId(), String.format("%.1f", sizeMb), totalMs);
            long start = System.currentTimeMillis();
            while (true) {
                long elapsed = System.currentTimeMillis() - start;
                double p = Math.min(1.0, (double) elapsed / totalMs);
                if (taskUpper.contains("STALL-" + marker) && p > 0.3) {
                    Thread.sleep(1000);                                      // progress 停止变化
                    continue;
                }
                if (taskUpper.contains("SLOW-" + marker)) {
                    p = Math.min(0.99, p / 1000);                            // 持续推进但永远达不到
                }
                job.progress = p;
                job.frames = (long) (p * totalFrames);
                if (taskUpper.contains("FAIL-" + marker) && p > 0.5) {
                    fail(job, logFile, "simulated algorithm failure at progress " + String.format("%.2f", p));
                    return;
                }
                if (taskUpper.contains("CRASH-" + marker) && p > 0.5) {
                    logLine(logFile, "simulated crash, process exits");
                    log.error("[{}] simulated crash for {}", algoName, req.taskId());
                    Runtime.getRuntime().halt(137);
                }
                if (p >= 1.0) {
                    break;
                }
                Thread.sleep(500);
            }
            writeOutput(req);
            job.progress = 1.0;
            job.frames = totalFrames;
            job.state = "SUCCEEDED";
            logLine(logFile, "succeeded");
            log.info("[{}] {} succeeded", algoName, req.taskId());
        } catch (Exception e) {
            fail(job, logFile, "exception: " + e.getMessage());
        }
    }

    private void fail(Job job, Path logFile, String message) {
        job.message = message;
        job.state = "FAILED";
        log.warn("[{}] {} failed: {}", algoName, job.req.taskId(), message);
        try {
            logLine(logFile, "FAILED: " + message);
        } catch (IOException ignored) {
            // ignore
        }
    }

    /** 输出写到临时目录，完成后 rename 并写 _SUCCESS */
    private void writeOutput(RunRequest req) throws IOException {
        Path out = Path.of(req.outputDir());
        Path tmp = out.resolveSibling(out.getFileName() + ".tmp");
        deleteRecursively(tmp);
        Files.createDirectories(tmp);
        StringBuilder sb = new StringBuilder();
        sb.append("algorithm=").append(algoName).append('\n')
                .append("stage=").append(req.stage()).append('\n')
                .append("finishedAt=").append(Instant.now()).append('\n');
        try (Stream<Path> files = Files.walk(Path.of(req.inputDir()))) {
            for (Path f : files.filter(Files::isRegularFile).toList()) {
                sb.append("input ").append(f.getFileName()).append(' ').append(Files.size(f)).append('\n');
            }
        }
        Files.writeString(tmp.resolve("result.txt"), sb.toString());
        deleteRecursively(out);
        Files.move(tmp, out, StandardCopyOption.ATOMIC_MOVE);
        Files.writeString(out.resolve("_SUCCESS"), "");
    }

    private static void logLine(Path logFile, String line) throws IOException {
        Files.createDirectories(logFile.getParent());
        Files.writeString(logFile, Instant.now() + " " + line + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            for (Path p : s.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
