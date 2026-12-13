package com.xxx.agent.task;

import com.xxx.agent.manager.PodRef;
import com.xxx.sched.api.dto.FailType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/** agent 侧只做 DML，不建表（方案 5.3） */
@Repository
public class TaskRepository {
    private final JdbcClient jdbc;

    public TaskRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** manager 接收任务：CAS WAITING -> RUNNING */
    public boolean claim(String taskId, String managerPod, String managerIp) {
        return jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'RUNNING', manager_pod = :managerPod, manager_ip = :managerIp,
                            executor_pod = NULL, executor_ip = NULL, executor_node = NULL,
                            started_at = now(), finished_at = NULL, updated_at = now()
                        WHERE task_id = :taskId AND status = 'WAITING'
                        """)
                .param("managerPod", managerPod)
                .param("managerIp", managerIp)
                .param("taskId", taskId)
                .update() == 1;
    }

    /** Nacos 发布失败时回滚 */
    public void rollbackClaim(String taskId, String managerPod) {
        jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'WAITING', manager_pod = NULL, manager_ip = NULL, started_at = NULL, updated_at = now()
                        WHERE task_id = :taskId AND status = 'RUNNING' AND manager_pod = :managerPod
                        """)
                .param("taskId", taskId)
                .param("managerPod", managerPod)
                .update();
    }

    public Optional<AgentTask> find(String taskId) {
        return jdbc.sql("SELECT task_id, oss_path, input_size_bytes, stage, status, manager_pod FROM sched_task WHERE task_id = :taskId")
                .param("taskId", taskId)
                .query(AgentTask.class)
                .optional();
    }

    public int getStage(String taskId) {
        return jdbc.sql("SELECT stage FROM sched_task WHERE task_id = :taskId")
                .param("taskId", taskId)
                .query(Integer.class)
                .single();
    }

    public void updateInputSize(String taskId, long size) {
        jdbc.sql("UPDATE sched_task SET input_size_bytes = :size, updated_at = now() WHERE task_id = :taskId")
                .param("size", size)
                .param("taskId", taskId)
                .update();
    }

    /** 记录执行 Pod（下发任务前） */
    public void bindExecutor(String taskId, String managerPod, PodRef executor) {
        jdbc.sql("""
                        UPDATE sched_task
                        SET executor_pod = :pod, executor_ip = :ip, executor_node = :node, updated_at = now()
                        WHERE task_id = :taskId AND status = 'RUNNING' AND manager_pod = :managerPod
                        """)
                .param("pod", executor.podName())
                .param("ip", executor.ip())
                .param("node", executor.nodeName())
                .param("taskId", taskId)
                .param("managerPod", managerPod)
                .update();
    }

    /** executor 推进 stage：只校验 stage 不校验 status，即使 manager 已失败，已完成的处理结果也会记下来 */
    public boolean advanceStage(String taskId, int fromStage, int toStage) {
        return jdbc.sql("UPDATE sched_task SET stage = :to, updated_at = now() WHERE task_id = :taskId AND stage = :from")
                .param("to", toStage)
                .param("taskId", taskId)
                .param("from", fromStage)
                .update() == 1;
    }

    public boolean complete(String taskId, String managerPod) {
        return jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'COMPLETED', finished_at = now(), updated_at = now(),
                            fail_stage = NULL, fail_type = NULL, fail_reason = NULL, failed_at = NULL   -- 清掉重提前的失败信息
                        WHERE task_id = :taskId AND status = 'RUNNING' AND manager_pod = :managerPod
                        """)
                .param("taskId", taskId)
                .param("managerPod", managerPod)
                .update() == 1;
    }

    public boolean fail(String taskId, String managerPod, int stage, FailType failType, PodRef executor, String reason) {
        return jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'FAILED', fail_stage = :stage, fail_type = :failType, fail_reason = :reason,
                            executor_pod = COALESCE(:execPod, executor_pod),
                            executor_ip = COALESCE(:execIp, executor_ip),
                            executor_node = COALESCE(:execNode, executor_node),
                            failed_at = now(), finished_at = now(), updated_at = now()
                        WHERE task_id = :taskId AND status = 'RUNNING' AND manager_pod = :managerPod
                        """)
                .param("stage", stage)
                .param("failType", failType.name())
                .param("reason", truncate(reason))
                .param("execPod", executor == null ? null : executor.podName())
                .param("execIp", executor == null ? null : executor.ip())
                .param("execNode", executor == null ? null : executor.nodeName())
                .param("taskId", taskId)
                .param("managerPod", managerPod)
                .update() == 1;
    }

    public static String truncate(String s) {
        if (s == null) {
            return null;
        }
        return s.length() <= 2000 ? s : s.substring(0, 2000);
    }
}
