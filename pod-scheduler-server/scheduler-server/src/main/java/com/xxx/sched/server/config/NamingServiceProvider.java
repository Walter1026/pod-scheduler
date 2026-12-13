package com.xxx.sched.server.config;

import com.alibaba.cloud.nacos.NacosDiscoveryProperties;
import com.alibaba.cloud.nacos.NacosServiceManager;
import com.alibaba.nacos.api.naming.NamingService;
import org.springframework.stereotype.Component;

@Component
public class NamingServiceProvider {
    private final NacosServiceManager nacosServiceManager;
    private final NacosDiscoveryProperties discoveryProperties;

    public NamingServiceProvider(NacosServiceManager nacosServiceManager, NacosDiscoveryProperties discoveryProperties) {
        this.nacosServiceManager = nacosServiceManager;
        this.discoveryProperties = discoveryProperties;
    }

    public NamingService get() {
        return nacosServiceManager.getNamingService(discoveryProperties.getNacosProperties());
    }

    public NacosDiscoveryProperties discoveryProperties() {
        return discoveryProperties;
    }
}
