package com.xxx.sched.server.task;

import com.xxx.sched.api.dto.FailType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

@Repository
public class TaskRepository {
    private static final String COLUMNS = """
            task_id, oss_path, input_size_bytes, stage, status, manager_pod, manager_ip, executor_pod, executor_ip,
            executor_node, fail_stage, fail_type, fail_reason, failed_at, resubmit_count, started_at, finished_at,
            created_at, updated_at""";

    private final JdbcClient jdbc;

    public TaskRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Task> find(String taskId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM sched_task WHERE task_id = :taskId")
                .param("taskId", taskId)
                .query(Task.class)
                .optional();
    }

    /** 业务表查不到：插入一条 FAILED(TASK_NOT_FOUND) 便于追查 */
    public int insertNotFound(String taskId) {
        return jdbc.sql("""
                        INSERT INTO sched_task (task_id, stage, status, fail_stage, fail_type, fail_reason, failed_at)
                        VALUES (:taskId, 1, 'FAILED', 1, :failType, 'task not found in business table', now())
                        ON CONFLICT (task_id) DO NOTHING
                        """)
                .param("taskId", taskId)
                .param("failType", FailType.TASK_NOT_FOUND.name())
                .update();
    }

    /** manager 消失判失败：带 manager_pod 条件，避免误改已经被重提的任务 */
    public int failManagerLost(String taskId, String managerPod, String reason) {
        return jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'FAILED', fail_stage = stage, fail_type = :failType, fail_reason = :reason,
                            failed_at = now(), finished_at = now(), updated_at = now()
                        WHERE task_id = :taskId AND status = 'RUNNING' AND manager_pod = :managerPod
                        """)
                .param("failType", FailType.MANAGER_LOST.name())
                .param("reason", truncate(reason))
                .param("taskId", taskId)
                .param("managerPod", managerPod)
                .update();
    }

    public List<Task> findRunningNotUpdatedSince(Duration age) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM sched_task
                        WHERE status = 'RUNNING' AND updated_at < now() - make_interval(secs => :secs)
                        ORDER BY updated_at
                        LIMIT 1000
                        """)
                .param("secs", (double) age.toSeconds())
                .query(Task.class)
                .list();
    }

    /** 人工重提：FAILED -> WAITING，从当前 stage 继续 */
    public int resubmit(String taskId) {
        return jdbc.sql("""
                        UPDATE sched_task
                        SET status = 'WAITING', resubmit_count = resubmit_count + 1,
                            started_at = NULL, finished_at = NULL, updated_at = now()
                        WHERE task_id = :taskId AND status = 'FAILED' AND fail_type IS DISTINCT FROM 'TASK_NOT_FOUND'
                        """)
                .param("taskId", taskId)
                .update();
    }

    public List<Task> list(TaskStatus status, String failType, int limit) {
        StringBuilder sql = new StringBuilder("SELECT " + COLUMNS + " FROM sched_task WHERE 1 = 1");
        if (status != null) {
            sql.append(" AND status = :status");
        }
        if (failType != null && !failType.isBlank()) {
            sql.append(" AND fail_type = :failType");
        }
        sql.append(" ORDER BY updated_at DESC LIMIT :limit");
        JdbcClient.StatementSpec spec = jdbc.sql(sql.toString()).param("limit", limit);
        if (status != null) {
            spec = spec.param("status", status.name());
        }
        if (failType != null && !failType.isBlank()) {
            spec = spec.param("failType", failType);
        }
        return spec.query(Task.class).list();
    }

    static String truncate(String s) {
        if (s == null) {
            return null;
        }
        return s.length() <= 2000 ? s : s.substring(0, 2000);
    }
}
