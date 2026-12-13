package com.xxx.sched.server.task;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class TaskService {
    private static final Logger log = LoggerFactory.getLogger(TaskService.class);

    private final TaskRepository taskRepository;
    private final TaskSourceRepository sourceRepository;

    public TaskService(TaskRepository taskRepository, TaskSourceRepository sourceRepository) {
        this.taskRepository = taskRepository;
        this.sourceRepository = sourceRepository;
    }

    /** 方案 5.2：从业务表查 OSS 地址建任务；查不到则记 TASK_NOT_FOUND */
    public Task createFromSourceIfAbsent(String taskId) {
        int inserted = sourceRepository.insertFromSource(taskId);
        if (inserted > 0) {
            log.info("task created from business table: taskId={}", taskId);
        }
        return taskRepository.find(taskId).orElseGet(() -> {
            taskRepository.insertNotFound(taskId);
            log.error("[ALERT] task not found in business table: taskId={}", taskId);
            return taskRepository.find(taskId).orElseThrow();
        });
    }
}
