package com.xxx.sched.server.task;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class ExecRecordRepository {
    private final JdbcClient jdbc;

    public ExecRecordRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<ExecRecord> findByTaskId(String taskId) {
        return jdbc.sql("""
                        SELECT id, task_id, stage, pod_name, pod_ip, node_name, boot_id, manager_pod, input_size_bytes,
                               timeout_sec, start_time, end_time, result, fail_type, fail_reason, log_path
                        FROM sched_task_exec_record
                        WHERE task_id = :taskId
                        ORDER BY id
                        """)
                .param("taskId", taskId)
                .query(ExecRecord.class)
                .list();
    }
}
