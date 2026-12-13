package com.xxx.agent.task;

import com.xxx.agent.api.dto.JobRequest;
import com.xxx.sched.api.dto.FailType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class ExecRecordRepository {
    public static final String RUNNING = "RUNNING";
    public static final String SUCCESS = "SUCCESS";
    public static final String FAILED = "FAILED";

    private final JdbcClient jdbc;

    public ExecRecordRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public long start(JobRequest job, String podName, String podIp, String nodeName, String bootId, int timeoutSec, String logPath) {
        return jdbc.sql("""
                        INSERT INTO sched_task_exec_record
                          (task_id, stage, pod_name, pod_ip, node_name, boot_id, manager_pod, input_size_bytes,
                           timeout_sec, start_time, result, log_path)
                        VALUES (:taskId, :stage, :podName, :podIp, :nodeName, :bootId, :managerPod, :size,
                                :timeoutSec, now(), 'RUNNING', :logPath)
                        RETURNING id
                        """)
                .param("taskId", job.taskId())
                .param("stage", job.stage())
                .param("podName", podName)
                .param("podIp", podIp)
                .param("nodeName", nodeName)
                .param("bootId", bootId)
                .param("managerPod", job.managerPod())
                .param("size", job.inputSizeBytes())
                .param("timeoutSec", timeoutSec)
                .param("logPath", logPath)
                .query(Long.class)
                .single();
    }

    public void finish(long id, String result, FailType failType, String reason) {
        jdbc.sql("""
                        UPDATE sched_task_exec_record
                        SET end_time = now(), result = :result, fail_type = :failType, fail_reason = :reason
                        WHERE id = :id AND result = 'RUNNING'
                        """)
                .param("result", result)
                .param("failType", failType == null ? null : failType.name())
                .param("reason", TaskRepository.truncate(reason))
                .param("id", id)
                .update();
    }

    /** 代理重启：把本 Pod 上仍为 RUNNING 的执行记录标记失败 */
    public int failRunningForPod(String podName, FailType failType, String reason) {
        return jdbc.sql("""
                        UPDATE sched_task_exec_record
                        SET end_time = now(), result = 'FAILED', fail_type = :failType, fail_reason = :reason
                        WHERE pod_name = :podName AND result = 'RUNNING'
                        """)
                .param("failType", failType.name())
                .param("reason", reason)
                .param("podName", podName)
                .update();
    }
}
