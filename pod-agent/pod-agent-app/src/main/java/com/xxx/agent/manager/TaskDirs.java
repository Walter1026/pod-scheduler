package com.xxx.agent.manager;

import com.xxx.agent.config.AgentProperties;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

/**
 * 共享磁盘目录（方案 9.6）：
 * <pre>
 * /data/tasks/{taskId}/
 * ├── input/            # manager 从 OSS 加载，含 _SUCCESS
 * ├── algo-a-output/    # 含 _SUCCESS
 * ├── algo-b-output/    # 含 _SUCCESS
 * └── logs/
 * </pre>
 */
@Component
public class TaskDirs {
    public static final String SUCCESS_MARKER = "_SUCCESS";

    private final AgentProperties props;

    public TaskDirs(AgentProperties props) {
        this.props = props;
    }

    public Path taskDir(String taskId) {
        return Path.of(props.dataRoot(), taskId);
    }

    /** stage 1 的输入是 OSS 下载目录；之后每个阶段的输入是上一个阶段的输出 */
    public Path inputDir(String taskId, int stage) {
        return stage <= 1 ? taskDir(taskId).resolve("input") : outputDir(taskId, stage - 1);
    }

    public Path outputDir(String taskId, int stage) {
        return taskDir(taskId).resolve(props.algorithmOfStage(stage) + "-output");
    }

    public Path logDir(String taskId) {
        return taskDir(taskId).resolve("logs");
    }
}
