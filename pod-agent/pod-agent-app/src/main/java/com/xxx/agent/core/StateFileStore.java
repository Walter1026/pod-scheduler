package com.xxx.agent.core;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.agent.config.AgentProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Optional;

/** 本地状态文件 /agent-state/state.json（emptyDir 卷）：容器重启后仍在，用于识别上次停在什么状态 */
@Component
public class StateFileStore {
    private static final Logger log = LoggerFactory.getLogger(StateFileStore.class);

    private final Path file;
    private final ObjectMapper mapper;

    @Autowired
    public StateFileStore(AgentProperties props, ObjectMapper objectMapper) {
        this(Path.of(props.stateFile()), objectMapper);
    }

    public StateFileStore(Path file, ObjectMapper objectMapper) {
        this.file = file;
        this.mapper = objectMapper.copy().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    public Optional<PodStateSnapshot> read() {
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        try {
            return Optional.of(mapper.readValue(file.toFile(), PodStateSnapshot.class));
        } catch (IOException e) {
            log.error("state file {} is corrupted, ignore it", file, e);
            return Optional.empty();
        }
    }

    /** 先写临时文件再原子替换，防止写一半时进程退出 */
    public synchronized void write(PodStateSnapshot snapshot) {
        try {
            Path dir = file.toAbsolutePath().getParent();
            if (dir != null) {
                Files.createDirectories(dir);
            }
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            Files.write(tmp, mapper.writeValueAsBytes(snapshot));
            try {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("write state file failed: " + file, e);
        }
    }

    public Path path() {
        return file;
    }
}
