package com.xxx.agent.manager;

import com.xxx.agent.api.dto.ExecutorAssignment;

import java.net.URI;

/** manager 持有的执行 Pod 引用 */
public record PodRef(String podName, String ip, int port, String nodeName, String bootId, String service) {

    public static PodRef of(ExecutorAssignment a) {
        return new PodRef(a.podName(), a.podIp(), a.port(), a.nodeName(), a.bootId(), a.service());
    }

    public URI uri() {
        return URI.create("http://" + ip + ":" + port);
    }
}
