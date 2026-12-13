package com.xxx.sched.server.leader;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;

/** 数据库租约选主（方案 2.3） */
@Repository
public class LeaderMapper {
    private final JdbcClient jdbc;

    public LeaderMapper(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * 抢主或续约，使用数据库时间避免机器时钟偏差。
     *
     * @return 当前任期号；没有返回行即抢主失败，返回 null
     */
    public Long tryAcquireOrRenew(String name, String instanceId, Duration lease) {
        return jdbc.sql("""
                        UPDATE sched_leader
                        SET epoch     = CASE WHEN holder = :id THEN epoch ELSE epoch + 1 END,
                            holder    = :id,
                            expire_at = clock_timestamp() + make_interval(secs => :lease)
                        WHERE name = :name
                          AND (holder = :id OR expire_at < clock_timestamp())
                        RETURNING epoch
                        """)
                .param("id", instanceId)
                .param("lease", (double) lease.toMillis() / 1000.0)
                .param("name", name)
                .query(Long.class)
                .optional()
                .orElse(null);
    }

    /** 主动释放（正常停机时），让备节点立即接管 */
    public int release(String name, String instanceId) {
        return jdbc.sql("UPDATE sched_leader SET expire_at = clock_timestamp() - INTERVAL '1 second' WHERE name = :name AND holder = :id")
                .param("name", name)
                .param("id", instanceId)
                .update();
    }

    public Optional<LeaderInfo> current(String name) {
        return jdbc.sql("""
                        SELECT name, holder, epoch, expire_at, (expire_at > clock_timestamp()) AS valid
                        FROM sched_leader WHERE name = :name
                        """)
                .param("name", name)
                .query(LeaderInfo.class)
                .optional();
    }

    public record LeaderInfo(String name, String holder, long epoch, OffsetDateTime expireAt, boolean valid) {
    }
}
