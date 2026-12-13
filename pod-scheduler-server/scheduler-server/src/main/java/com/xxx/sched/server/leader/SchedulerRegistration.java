package com.xxx.sched.server.leader;

import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.sched.server.config.NamingServiceProvider;
import com.xxx.sched.server.config.SchedulerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Map;

/** 只有主节点注册到 Nacos 的 scheduler-server 服务，manager 按服务名调用时只会找到主节点 */
@Component
public class SchedulerRegistration {
    private static final Logger log = LoggerFactory.getLogger(SchedulerRegistration.class);

    private final NamingServiceProvider naming;
    private final SchedulerProperties props;
    private final int port;
    private volatile boolean registered;

    public SchedulerRegistration(NamingServiceProvider naming, SchedulerProperties props, @Value("${server.port:8080}") int port) {
        this.naming = naming;
        this.props = props;
        this.port = port;
    }

    public synchronized void register(long epoch) throws Exception {
        Instance instance = new Instance();
        instance.setIp(ip());
        instance.setPort(port);
        instance.setEphemeral(true);
        instance.setMetadata(Map.of("instanceId", props.instanceId(), "epoch", String.valueOf(epoch)));
        naming.get().registerInstance(props.leader().serviceName(), group(), instance);
        registered = true;
        log.info("registered {} to nacos as leader: {}:{}", props.leader().serviceName(), ip(), port);
    }

    public synchronized void deregister() {
        if (!registered) {
            return;
        }
        try {
            naming.get().deregisterInstance(props.leader().serviceName(), group(), ip(), port);
            log.info("deregistered {} from nacos", props.leader().serviceName());
        } catch (Exception e) {
            log.warn("deregister scheduler from nacos failed: {}", e.getMessage());
        } finally {
            registered = false;
        }
    }

    public boolean isRegistered() {
        return registered;
    }

    private String ip() {
        return naming.discoveryProperties().getIp();
    }

    private String group() {
        return naming.discoveryProperties().getGroup();
    }
}
