package com.xxx.agent.core;

import com.alibaba.cloud.nacos.NacosDiscoveryProperties;
import com.alibaba.cloud.nacos.NacosServiceManager;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.AgentProperties;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Nacos 注册与元数据（方案 4.3）：用同一个 ip/port 重新调用 registerInstance 覆盖元数据。临时实例，Pod 消失后自动摘除。
 */
@Component
public class NacosRegistrar {
    private final NacosServiceManager nacosServiceManager;
    private final NacosDiscoveryProperties discoveryProperties;
    private final AgentPodProperties pod;
    private final String group;

    public NacosRegistrar(NacosServiceManager nacosServiceManager, NacosDiscoveryProperties discoveryProperties,
                          AgentPodProperties pod, AgentProperties props) {
        this.nacosServiceManager = nacosServiceManager;
        this.discoveryProperties = discoveryProperties;
        this.pod = pod;
        this.group = props.podGroup();
    }

    public synchronized void publish(Map<String, String> metadata) {
        Instance instance = new Instance();
        instance.setIp(pod.ip());
        instance.setPort(pod.port());
        instance.setEphemeral(true);
        instance.setMetadata(metadata);
        try {
            namingService().registerInstance(pod.nacosService(), group, instance);
        } catch (NacosException e) {
            throw new IllegalStateException("publish pod state to nacos failed", e);
        }
    }

    public void deregister() throws NacosException {
        namingService().deregisterInstance(pod.nacosService(), group, pod.ip(), pod.port());
    }

    /** 查询某个服务的健康实例（使用订阅缓存，实时性依赖推送） */
    public List<Instance> instances(String service) throws NacosException {
        return namingService().selectInstances(service, group, true, true);
    }

    public NamingService namingService() {
        return nacosServiceManager.getNamingService(discoveryProperties.getNacosProperties());
    }
}
