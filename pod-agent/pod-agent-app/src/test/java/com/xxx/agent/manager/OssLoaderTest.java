package com.xxx.agent.manager;

import com.xxx.agent.AgentTestFixtures;
import com.xxx.agent.config.AgentProperties;
import com.xxx.agent.manager.OssLoader.OssLocation;
import com.xxx.sched.api.dto.FailType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OssLoaderTest {

    @TempDir
    Path tempDir;

    @Test
    void ossLocationParseSupportsS3OssAndBarePaths() {
        assertThat(OssLocation.parse("s3://my-bucket/videos/t1/")).isEqualTo(new OssLocation("my-bucket", "videos/t1/"));
        assertThat(OssLocation.parse("oss://vid-bucket/a/b.mp4")).isEqualTo(new OssLocation("vid-bucket", "a/b.mp4"));
        assertThat(OssLocation.parse("  raw-bucket/prefix/path  ")).isEqualTo(new OssLocation("raw-bucket", "prefix/path"));
        assertThat(OssLocation.parse("s3://only-bucket")).isEqualTo(new OssLocation("only-bucket", ""));
        assertThat(OssLocation.parse("only-bucket")).isEqualTo(new OssLocation("only-bucket", ""));
    }

    @Test
    void ossLocationParseRejectsNullAndBlankPaths() {
        assertThatThrownBy(() -> OssLocation.parse(null))
                .isInstanceOf(FlowException.class)
                .extracting(e -> ((FlowException) e).failType())
                .isEqualTo(FailType.OSS_LOAD_FAILED);

        assertThatThrownBy(() -> OssLocation.parse("   "))
                .isInstanceOf(FlowException.class)
                .extracting(e -> ((FlowException) e).failType())
                .isEqualTo(FailType.OSS_LOAD_FAILED);
    }

    @Test
    void taskDirsResolvesStageInputOutputAndLogPaths() {
        AgentProperties props = AgentTestFixtures.fastProps(tempDir.resolve("state.json").toString(), "/data/tasks");
        TaskDirs dirs = new TaskDirs(props);

        assertThat(dirs.inputDir("t1", 1)).isEqualTo(Path.of("/data/tasks/t1/input"));
        assertThat(dirs.outputDir("t1", 1)).isEqualTo(Path.of("/data/tasks/t1/algo-a-output"));
        assertThat(dirs.inputDir("t1", 2)).isEqualTo(Path.of("/data/tasks/t1/algo-a-output"));
        assertThat(dirs.outputDir("t1", 2)).isEqualTo(Path.of("/data/tasks/t1/algo-b-output"));
        assertThat(dirs.logDir("t1")).isEqualTo(Path.of("/data/tasks/t1/logs"));
    }
}
