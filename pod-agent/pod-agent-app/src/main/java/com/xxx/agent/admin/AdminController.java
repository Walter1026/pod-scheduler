package com.xxx.agent.admin;

import com.xxx.agent.config.AgentPodProperties;
import com.xxx.agent.config.BootInfo;
import com.xxx.agent.core.PodStateHolder;
import com.xxx.agent.core.PodStateSnapshot;
import com.xxx.sched.api.dto.ApiResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/** 排空（发布 / 节点维护，方案 12.4）与只读现场查看 */
@RestController
public class AdminController {
    private final PodStateHolder stateHolder;
    private final AgentPodProperties pod;
    private final BootInfo bootInfo;

    public AdminController(PodStateHolder stateHolder, AgentPodProperties pod, BootInfo bootInfo) {
        this.stateHolder = stateHolder;
        this.pod = pod;
        this.bootInfo = bootInfo;
    }

    @PostMapping("/agent/admin/drain")
    public ApiResult<PodStateSnapshot> drain() {
        return ApiResult.ok(stateHolder.drain());
    }

    @GetMapping("/agent/admin/state")
    public ApiResult<Map<String, Object>> state() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("pod", pod);
        m.put("service", pod.nacosService());
        m.put("bootId", bootInfo.bootId());
        m.put("registered", stateHolder.isRegistered());
        m.put("state", stateHolder.current());
        return ApiResult.ok(m);
    }
}
