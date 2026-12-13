package com.xxx.sched.server.task;

import com.xxx.sched.server.config.SchedulerProperties;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.regex.Pattern;

/**
 * 业务表（只读）。如果业务表在另一个库，只需给它配置第二个数据源（方案 5.2）。
 */
@Repository
public class TaskSourceRepository {
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_.]*");

    private final JdbcClient jdbc;
    private final String insertSql;

    public TaskSourceRepository(JdbcClient jdbc, SchedulerProperties props) {
        this.jdbc = jdbc;
        SchedulerProperties.TaskSource src = props.taskSource();
        String table = identifier(src.table());
        String idCol = identifier(src.taskIdColumn());
        String ossCol = identifier(src.ossPathColumn());
        this.insertSql = """
                INSERT INTO sched_task (task_id, oss_path, stage, status)
                SELECT b.%s, b.%s, 1, 'WAITING'
                FROM %s b
                WHERE b.%s = :taskId
                ON CONFLICT (task_id) DO NOTHING
                """.formatted(idCol, ossCol, table, idCol);
    }

    /** @return 插入行数；已存在或业务表查不到时为 0 */
    public int insertFromSource(String taskId) {
        return jdbc.sql(insertSql).param("taskId", taskId).update();
    }

    private static String identifier(String s) {
        if (s == null || !IDENTIFIER.matcher(s).matches()) {
            throw new IllegalArgumentException("illegal sql identifier: " + s);
        }
        return s;
    }
}
