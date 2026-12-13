package com.xxx.agent.manager;

import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.task.AgentTask;
import com.xxx.agent.task.TaskRepository;
import com.xxx.sched.api.dto.FailType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * OSS 加载（方案 9.3）：
 * <ul>
 *     <li>列举 OSS 前缀下的对象，累加得到视频总大小，回写 sched_task.input_size_bytes；stage 2 直接复用这个值</li>
 *     <li>下载时限 = base + 大小 / 最低带宽，超过时限即 OSS_LOAD_FAILED</li>
 *     <li>先下载到临时目录，校验后原子 rename，再写入 _SUCCESS；_SUCCESS 已存在就跳过</li>
 * </ul>
 * 生产环境大文件建议换成 SDK 的分片并发下载 + 断点续传（如阿里云 OSS DownloadFileRequest 开启 checkpoint）。
 */
@Component
public class OssLoader {
    private static final Logger log = LoggerFactory.getLogger(OssLoader.class);
    private static final int BUFFER = 1 << 20;

    private final ObjectProvider<S3Client> s3;
    private final TaskRepository taskRepository;
    private final TaskDirs dirs;
    private final AgentProperties props;

    public OssLoader(ObjectProvider<S3Client> s3, TaskRepository taskRepository, TaskDirs dirs, AgentProperties props) {
        this.s3 = s3;
        this.taskRepository = taskRepository;
        this.dirs = dirs;
        this.props = props;
    }

    /** 预计完成准备的截止时间，带给 executor 的 reserve 请求 */
    public long estimatePrepareDeadline(String taskId, int stage) {
        if (stage > 1) {
            return System.currentTimeMillis() + props.oss().baseTimeout().toMillis();
        }
        Long size = taskRepository.find(taskId).map(AgentTask::inputSizeBytes).orElse(null);
        long timeout = size == null ? props.manager().defaultPrepareTimeout().toMillis() : props.oss().downloadTimeout(size).toMillis();
        return System.currentTimeMillis() + timeout;
    }

    public void ensureLoaded(String taskId, int stage) {
        try {
            if (stage <= 1) {
                loadFromOss(taskId);
            } else {
                checkPreviousOutput(taskId, stage);
            }
        } catch (FlowException e) {
            throw e;
        } catch (Exception e) {
            if (Thread.currentThread().isInterrupted() || e instanceof InterruptedException) {
                throw new FlowException(FailType.OSS_LOAD_FAILED, "oss load cancelled", e);
            }
            throw new FlowException(FailType.OSS_LOAD_FAILED, "oss load failed: " + e.getMessage(), e);
        }
    }

    private void checkPreviousOutput(String taskId, int stage) throws IOException {
        Path input = dirs.inputDir(taskId, stage);
        if (!Files.exists(input.resolve(TaskDirs.SUCCESS_MARKER))) {
            throw new FlowException(FailType.AGENT_ERROR, null, "previous stage output not found: " + input);
        }
        AgentTask task = taskRepository.find(taskId).orElseThrow();
        if (task.inputSizeBytes() == null) {
            Path original = dirs.inputDir(taskId, 1);
            Path base = Files.exists(original) ? original : input;
            taskRepository.updateInputSize(taskId, dirSize(base));
        }
    }

    private void loadFromOss(String taskId) throws Exception {
        Path input = dirs.inputDir(taskId, 1);
        AgentTask task = taskRepository.find(taskId).orElseThrow(() -> new IllegalStateException("task not found: " + taskId));
        if (Files.exists(input.resolve(TaskDirs.SUCCESS_MARKER))) {
            log.info("input already loaded, skip: {}", input);
            if (task.inputSizeBytes() == null) {
                taskRepository.updateInputSize(taskId, dirSize(input));
            }
            return;
        }
        OssLocation loc = OssLocation.parse(task.ossPath());
        S3Client client = s3.getObject();
        List<S3Object> objects = new ArrayList<>();
        client.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(loc.bucket()).prefix(loc.prefix()).build())
                .contents()
                .forEach(o -> {
                    if (!o.key().endsWith("/")) {
                        objects.add(o);
                    }
                });
        if (objects.isEmpty()) {
            throw new FlowException(FailType.OSS_LOAD_FAILED, null, "no object under " + task.ossPath());
        }
        long totalSize = objects.stream().mapToLong(S3Object::size).sum();
        taskRepository.updateInputSize(taskId, totalSize);
        long deadline = System.currentTimeMillis() + props.oss().downloadTimeout(totalSize).toMillis();
        log.info("loading {} objects ({} bytes) from {}, deadline in {}s", objects.size(), totalSize, task.ossPath(),
                (deadline - System.currentTimeMillis()) / 1000);

        Path tmp = input.resolveSibling("input.tmp-" + UUID.randomUUID());
        Files.createDirectories(tmp);
        try {
            long downloaded = 0;
            for (S3Object o : objects) {
                String relative = o.key().substring(loc.prefix().length());
                if (relative.isEmpty()) {
                    relative = Path.of(o.key()).getFileName().toString();
                }
                Path target = tmp.resolve(relative).normalize();
                if (!target.startsWith(tmp)) {
                    throw new IllegalStateException("illegal object key: " + o.key());
                }
                Files.createDirectories(target.getParent());
                downloaded += download(client, loc.bucket(), o.key(), target, deadline);
            }
            if (downloaded != totalSize) {
                throw new IllegalStateException("size mismatch: expected " + totalSize + ", got " + downloaded);
            }
            deleteRecursively(input);
            Files.move(tmp, input, StandardCopyOption.ATOMIC_MOVE);
            Files.writeString(input.resolve(TaskDirs.SUCCESS_MARKER), String.valueOf(totalSize));
            log.info("input loaded: {} ({} bytes)", input, totalSize);
        } finally {
            deleteRecursively(tmp);
        }
    }

    private long download(S3Client client, String bucket, String key, Path target, long deadline) throws Exception {
        long n = 0;
        byte[] buf = new byte[BUFFER];
        try (ResponseInputStream<GetObjectResponse> in = client.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build());
             OutputStream out = Files.newOutputStream(target)) {
            int r;
            while ((r = read(in, buf)) >= 0) {
                out.write(buf, 0, r);
                n += r;
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("download interrupted");
                }
                if (System.currentTimeMillis() > deadline) {
                    throw new FlowException(FailType.OSS_LOAD_FAILED, null, "oss download timeout");
                }
            }
        }
        return n;
    }

    private static int read(InputStream in, byte[] buf) throws IOException {
        return in.read(buf);
    }

    static long dirSize(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return 0;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().equals(TaskDirs.SUCCESS_MARKER))
                    .mapToLong(p -> {
                        try {
                            return Files.size(p);
                        } catch (IOException e) {
                            return 0;
                        }
                    }).sum();
        }
    }

    static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            for (Path p : s.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    /** 支持 {@code s3://bucket/prefix}、{@code oss://bucket/prefix}、{@code bucket/prefix} */
    public record OssLocation(String bucket, String prefix) {
        public static OssLocation parse(String path) {
            if (path == null || path.isBlank()) {
                throw new FlowException(FailType.OSS_LOAD_FAILED, null, "oss path is empty");
            }
            String p = path.trim();
            int scheme = p.indexOf("://");
            if (scheme >= 0) {
                p = p.substring(scheme + 3);
            }
            int slash = p.indexOf('/');
            if (slash <= 0) {
                return new OssLocation(p, "");
            }
            return new OssLocation(p.substring(0, slash), p.substring(slash + 1));
        }
    }
}
