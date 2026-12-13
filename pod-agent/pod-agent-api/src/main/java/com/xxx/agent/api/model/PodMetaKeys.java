package com.xxx.agent.api.model;

/** Nacos 实例元数据 key（方案 4.3） */
public final class PodMetaKeys {
    public static final String POD_NAME = "podName";
    public static final String POD_IP = "podIp";
    public static final String NODE_NAME = "nodeName";
    public static final String ROLE = "role";
    public static final String RESOURCE = "resource";
    public static final String ALGORITHM = "algorithm";
    public static final String BOOT_ID = "bootId";
    public static final String BUSY = "busy";
    public static final String STATE = "state";
    public static final String TASK_ID = "taskId";
    public static final String STAGE = "stage";
    public static final String MANAGER_ADDR = "managerAddr";
    public static final String FAIL_TYPE = "failType";
    public static final String STATE_SINCE = "stateSince";
    public static final String VERSION = "version";

    /** Namespace pod-scheduler 下执行/管理 Pod 的分组 */
    public static final String POD_GROUP = "POD_POOL";

    private PodMetaKeys() {
    }
}
