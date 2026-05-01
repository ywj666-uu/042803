package com.scheduler.k8s;

import java.util.*;

/**
 * 调度器CRD定义
 * 
 * <p>定义Kubernetes CustomResourceDefinition (CRD)，用于描述调度器实例。
 * 这是K8s Operator模式的核心，Operator会监听这些CRD资源并做出响应。</p>
 * 
 * <p>CRD示例（YAML）：</p>
 * <pre>
 * apiVersion: scheduler.example.com/v1
 * kind: TaskScheduler
 * metadata:
 *   name: production-scheduler
 *   namespace: default
 * spec:
 *   replicas: 3
 *   image: scheduler:v1.0.0
 *   resources:
 *     limits:
 *       cpu: "2"
 *       memory: "4Gi"
 *     requests:
 *       cpu: "1"
 *       memory: "2Gi"
 *   autoscaling:
 *     enabled: true
 *     minReplicas: 2
 *     maxReplicas: 10
 *     targetCPUUtilization: 70
 *     targetQueueUtilization: 80
 *   config:
 *     maxConcurrency: 100
 *     rateLimit: 1000
 *     retryPolicy:
 *       maxRetries: 3
 *       retryDelay: 1000
 * status:
 *   readyReplicas: 3
 *   currentReplicas: 3
 *   queueLength: 45
 *   runningTasks: 78
 *   lastScaleTime: "2026-04-28T10:30:00Z"
 * </pre>
 */
public class SchedulerCRD {

    // ==================== API版本和类型 ====================
    
    /** API组 */
    public static final String API_GROUP = "scheduler.example.com";
    
    /** API版本 */
    public static final String API_VERSION = API_GROUP + "/v1";
    
    /** 资源类型 */
    public static final String KIND = "TaskScheduler";
    
    /** 资源复数形式 */
    public static final String PLURAL = "taskschedulers";
    
    /** 资源单数形式 */
    public static final String SINGULAR = "taskscheduler";

    // ==================== 元数据 ====================
    
    /** 资源名称 */
    private String name;
    
    /** 命名空间 */
    private String namespace = "default";
    
    /** 标签 */
    private final Map<String, String> labels = new LinkedHashMap<>();
    
    /** 注解 */
    private final Map<String, String> annotations = new LinkedHashMap<>();
    
    /** UID */
    private String uid;
    
    /** 资源版本 */
    private String resourceVersion;
    
    /** 创建时间 */
    private long creationTimestamp;

    // ==================== 规格定义 ====================
    
    /** 规格 */
    private final Spec spec = new Spec();

    // ==================== 状态定义 ====================
    
    /** 状态 */
    private final Status status = new Status();

    // ==================== 规格内部类 ====================
    
    /**
     * CRD规格
     */
    public static class Spec {
        /** 副本数 */
        private int replicas = 1;
        
        /** 镜像 */
        private String image = "scheduler:latest";
        
        /** 镜像拉取策略 */
        private String imagePullPolicy = "IfNotPresent";
        
        /** 资源配置 */
        private final Resources resources = new Resources();
        
        /** 自动伸缩配置 */
        private final AutoScaling autoScaling = new AutoScaling();
        
        /** 调度器配置 */
        private final SchedulerConfig config = new SchedulerConfig();
        
        /** 环境变量 */
        private final Map<String, String> env = new LinkedHashMap<>();
        
        /** 节点选择器 */
        private final Map<String, String> nodeSelector = new LinkedHashMap<>();
        
        /** 污点容忍 */
        private final List<Toleration> tolerations = new ArrayList<>();
        
        /** 亲和性配置 */
        private final Affinity affinity = new Affinity();

        public int getReplicas() { return replicas; }
        public void setReplicas(int replicas) { this.replicas = replicas; }
        public String getImage() { return image; }
        public void setImage(String image) { this.image = image; }
        public String getImagePullPolicy() { return imagePullPolicy; }
        public void setImagePullPolicy(String imagePullPolicy) { this.imagePullPolicy = imagePullPolicy; }
        public Resources getResources() { return resources; }
        public AutoScaling getAutoScaling() { return autoScaling; }
        public SchedulerConfig getConfig() { return config; }
        public Map<String, String> getEnv() { return env; }
        public Map<String, String> getNodeSelector() { return nodeSelector; }
        public List<Toleration> getTolerations() { return tolerations; }
        public Affinity getAffinity() { return affinity; }
    }

    /**
     * 资源配置
     */
    public static class Resources {
        /** CPU限制（如 "2" 或 "500m"） */
        private String cpuLimit = "2";
        
        /** 内存限制（如 "4Gi"） */
        private String memoryLimit = "4Gi";
        
        /** CPU请求 */
        private String cpuRequest = "1";
        
        /** 内存请求 */
        private String memoryRequest = "2Gi";

        public String getCpuLimit() { return cpuLimit; }
        public void setCpuLimit(String cpuLimit) { this.cpuLimit = cpuLimit; }
        public String getMemoryLimit() { return memoryLimit; }
        public void setMemoryLimit(String memoryLimit) { this.memoryLimit = memoryLimit; }
        public String getCpuRequest() { return cpuRequest; }
        public void setCpuRequest(String cpuRequest) { this.cpuRequest = cpuRequest; }
        public String getMemoryRequest() { return memoryRequest; }
        public void setMemoryRequest(String memoryRequest) { this.memoryRequest = memoryRequest; }
    }

    /**
     * 自动伸缩配置
     */
    public static class AutoScaling {
        /** 是否启用自动伸缩 */
        private boolean enabled = false;
        
        /** 最小副本数 */
        private int minReplicas = 1;
        
        /** 最大副本数 */
        private int maxReplicas = 10;
        
        /** 目标CPU使用率（百分比） */
        private int targetCPUUtilization = 70;
        
        /** 目标内存使用率（百分比） */
        private int targetMemoryUtilization = 80;
        
        /** 目标队列使用率（百分比） */
        private int targetQueueUtilization = 80;
        
        /** 缩放冷却时间（秒） */
        private int scaleDownCoolDownSeconds = 300;
        
        /** 放大冷却时间（秒） */
        private int scaleUpCoolDownSeconds = 60;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getMinReplicas() { return minReplicas; }
        public void setMinReplicas(int minReplicas) { this.minReplicas = minReplicas; }
        public int getMaxReplicas() { return maxReplicas; }
        public void setMaxReplicas(int maxReplicas) { this.maxReplicas = maxReplicas; }
        public int getTargetCPUUtilization() { return targetCPUUtilization; }
        public void setTargetCPUUtilization(int targetCPUUtilization) { this.targetCPUUtilization = targetCPUUtilization; }
        public int getTargetMemoryUtilization() { return targetMemoryUtilization; }
        public void setTargetMemoryUtilization(int targetMemoryUtilization) { this.targetMemoryUtilization = targetMemoryUtilization; }
        public int getTargetQueueUtilization() { return targetQueueUtilization; }
        public void setTargetQueueUtilization(int targetQueueUtilization) { this.targetQueueUtilization = targetQueueUtilization; }
        public int getScaleDownCoolDownSeconds() { return scaleDownCoolDownSeconds; }
        public void setScaleDownCoolDownSeconds(int scaleDownCoolDownSeconds) { this.scaleDownCoolDownSeconds = scaleDownCoolDownSeconds; }
        public int getScaleUpCoolDownSeconds() { return scaleUpCoolDownSeconds; }
        public void setScaleUpCoolDownSeconds(int scaleUpCoolDownSeconds) { this.scaleUpCoolDownSeconds = scaleUpCoolDownSeconds; }
    }

    /**
     * 调度器配置
     */
    public static class SchedulerConfig {
        /** 最大并发数 */
        private int maxConcurrency = 100;
        
        /** 速率限制（每秒） */
        private double rateLimit = 1000.0;
        
        /** 最大任务队列大小 */
        private int maxQueueSize = 10000;
        
        /** 任务执行超时（毫秒） */
        private long taskTimeoutMs = 300000;
        
        /** 重试策略 */
        private final RetryPolicy retryPolicy = new RetryPolicy();
        
        /** 熔断配置 */
        private final CircuitBreakerConfig circuitBreaker = new CircuitBreakerConfig();

        public int getMaxConcurrency() { return maxConcurrency; }
        public void setMaxConcurrency(int maxConcurrency) { this.maxConcurrency = maxConcurrency; }
        public double getRateLimit() { return rateLimit; }
        public void setRateLimit(double rateLimit) { this.rateLimit = rateLimit; }
        public int getMaxQueueSize() { return maxQueueSize; }
        public void setMaxQueueSize(int maxQueueSize) { this.maxQueueSize = maxQueueSize; }
        public long getTaskTimeoutMs() { return taskTimeoutMs; }
        public void setTaskTimeoutMs(long taskTimeoutMs) { this.taskTimeoutMs = taskTimeoutMs; }
        public RetryPolicy getRetryPolicy() { return retryPolicy; }
        public CircuitBreakerConfig getCircuitBreaker() { return circuitBreaker; }
    }

    /**
     * 重试策略
     */
    public static class RetryPolicy {
        /** 最大重试次数 */
        private int maxRetries = 3;
        
        /** 重试延迟（毫秒） */
        private long retryDelayMs = 1000;
        
        /** 最大重试延迟（毫秒） */
        private long maxRetryDelayMs = 30000;
        
        /** 重试延迟乘数（指数退避） */
        private double backoffMultiplier = 2.0;

        public int getMaxRetries() { return maxRetries; }
        public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
        public long getRetryDelayMs() { return retryDelayMs; }
        public void setRetryDelayMs(long retryDelayMs) { this.retryDelayMs = retryDelayMs; }
        public long getMaxRetryDelayMs() { return maxRetryDelayMs; }
        public void setMaxRetryDelayMs(long maxRetryDelayMs) { this.maxRetryDelayMs = maxRetryDelayMs; }
        public double getBackoffMultiplier() { return backoffMultiplier; }
        public void setBackoffMultiplier(double backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }
    }

    /**
     * 熔断器配置
     */
    public static class CircuitBreakerConfig {
        /** 失败阈值百分比 */
        private int failureThresholdPercent = 50;
        
        /** 窗口大小 */
        private int windowSize = 100;
        
        /** 等待持续时间（毫秒） */
        private long waitDurationMs = 5000;
        
        /** 半打开请求数 */
        private int halfOpenRequests = 5;

        public int getFailureThresholdPercent() { return failureThresholdPercent; }
        public void setFailureThresholdPercent(int failureThresholdPercent) { this.failureThresholdPercent = failureThresholdPercent; }
        public int getWindowSize() { return windowSize; }
        public void setWindowSize(int windowSize) { this.windowSize = windowSize; }
        public long getWaitDurationMs() { return waitDurationMs; }
        public void setWaitDurationMs(long waitDurationMs) { this.waitDurationMs = waitDurationMs; }
        public int getHalfOpenRequests() { return halfOpenRequests; }
        public void setHalfOpenRequests(int halfOpenRequests) { this.halfOpenRequests = halfOpenRequests; }
    }

    /**
     * 污点容忍
     */
    public static class Toleration {
        private String key;
        private String operator = "Equal";
        private String value;
        private String effect;
        private Long tolerationSeconds;

        public String getKey() { return key; }
        public void setKey(String key) { this.key = key; }
        public String getOperator() { return operator; }
        public void setOperator(String operator) { this.operator = operator; }
        public String getValue() { return value; }
        public void setValue(String value) { this.value = value; }
        public String getEffect() { return effect; }
        public void setEffect(String effect) { this.effect = effect; }
        public Long getTolerationSeconds() { return tolerationSeconds; }
        public void setTolerationSeconds(Long tolerationSeconds) { this.tolerationSeconds = tolerationSeconds; }
    }

    /**
     * 亲和性配置
     */
    public static class Affinity {
        private final Map<String, String> podAffinity = new LinkedHashMap<>();
        private final Map<String, String> podAntiAffinity = new LinkedHashMap<>();
        private final Map<String, String> nodeAffinity = new LinkedHashMap<>();

        public Map<String, String> getPodAffinity() { return podAffinity; }
        public Map<String, String> getPodAntiAffinity() { return podAntiAffinity; }
        public Map<String, String> getNodeAffinity() { return nodeAffinity; }
    }

    // ==================== 状态内部类 ====================
    
    /**
     * CRD状态
     */
    public static class Status {
        /** 当前副本数 */
        private int currentReplicas = 0;
        
        /** 就绪副本数 */
        private int readyReplicas = 0;
        
        /** 期望副本数 */
        private int desiredReplicas = 0;
        
        /** 队列长度 */
        private long queueLength = 0;
        
        /** 运行中任务数 */
        private long runningTasks = 0;
        
        /** 已完成任务数 */
        private long completedTasks = 0;
        
        /** 失败任务数 */
        private long failedTasks = 0;
        
        /** CPU使用率（百分比） */
        private int cpuUtilizationPercent = 0;
        
        /** 内存使用率（百分比） */
        private int memoryUtilizationPercent = 0;
        
        /** 队列使用率（百分比） */
        private int queueUtilizationPercent = 0;
        
        /** 最后缩放时间 */
        private long lastScaleTime = 0;
        
        /** 最后缩放原因 */
        private String lastScaleReason;
        
        /** 最后缩放方向（"up"或"down"） */
        private String lastScaleDirection;
        
        /** 条件列表 */
        private final List<Condition> conditions = new ArrayList<>();
        
        /** Pod状态 */
        private final Map<String, PodStatus> podStatuses = new LinkedHashMap<>();

        public int getCurrentReplicas() { return currentReplicas; }
        public void setCurrentReplicas(int currentReplicas) { this.currentReplicas = currentReplicas; }
        public int getReadyReplicas() { return readyReplicas; }
        public void setReadyReplicas(int readyReplicas) { this.readyReplicas = readyReplicas; }
        public int getDesiredReplicas() { return desiredReplicas; }
        public void setDesiredReplicas(int desiredReplicas) { this.desiredReplicas = desiredReplicas; }
        public long getQueueLength() { return queueLength; }
        public void setQueueLength(long queueLength) { this.queueLength = queueLength; }
        public long getRunningTasks() { return runningTasks; }
        public void setRunningTasks(long runningTasks) { this.runningTasks = runningTasks; }
        public long getCompletedTasks() { return completedTasks; }
        public void setCompletedTasks(long completedTasks) { this.completedTasks = completedTasks; }
        public long getFailedTasks() { return failedTasks; }
        public void setFailedTasks(long failedTasks) { this.failedTasks = failedTasks; }
        public int getCpuUtilizationPercent() { return cpuUtilizationPercent; }
        public void setCpuUtilizationPercent(int cpuUtilizationPercent) { this.cpuUtilizationPercent = cpuUtilizationPercent; }
        public int getMemoryUtilizationPercent() { return memoryUtilizationPercent; }
        public void setMemoryUtilizationPercent(int memoryUtilizationPercent) { this.memoryUtilizationPercent = memoryUtilizationPercent; }
        public int getQueueUtilizationPercent() { return queueUtilizationPercent; }
        public void setQueueUtilizationPercent(int queueUtilizationPercent) { this.queueUtilizationPercent = queueUtilizationPercent; }
        public long getLastScaleTime() { return lastScaleTime; }
        public void setLastScaleTime(long lastScaleTime) { this.lastScaleTime = lastScaleTime; }
        public String getLastScaleReason() { return lastScaleReason; }
        public void setLastScaleReason(String lastScaleReason) { this.lastScaleReason = lastScaleReason; }
        public String getLastScaleDirection() { return lastScaleDirection; }
        public void setLastScaleDirection(String lastScaleDirection) { this.lastScaleDirection = lastScaleDirection; }
        public List<Condition> getConditions() { return conditions; }
        public Map<String, PodStatus> getPodStatuses() { return podStatuses; }
    }

    /**
     * 状态条件
     */
    public static class Condition {
        /** 类型（如 "Available", "Progressing", "Degraded"） */
        private String type;
        
        /** 状态（"True", "False", "Unknown"） */
        private String status;
        
        /** 原因 */
        private String reason;
        
        /** 消息 */
        private String message;
        
        /** 最后转换时间 */
        private long lastTransitionTime;

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getStatus() { return status; }
        public void setStatus(String status) { this.status = status; }
        public String getReason() { return reason; }
        public void setReason(String reason) { this.reason = reason; }
        public String getMessage() { return message; }
        public void setMessage(String message) { this.message = message; }
        public long getLastTransitionTime() { return lastTransitionTime; }
        public void setLastTransitionTime(long lastTransitionTime) { this.lastTransitionTime = lastTransitionTime; }
    }

    /**
     * Pod状态
     */
    public static class PodStatus {
        /** Pod名称 */
        private String name;
        
        /** Pod IP */
        private String podIP;
        
        /** 主机IP */
        private String hostIP;
        
        /** 状态 */
        private String phase;
        
        /** 运行中任务数 */
        private long runningTasks;
        
        /** 队列长度 */
        private long queueLength;
        
        /** CPU使用率 */
        private int cpuUtilizationPercent;
        
        /** 内存使用率 */
        private int memoryUtilizationPercent;
        
        /** 就绪时间 */
        private long readyTime;

        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public String getPodIP() { return podIP; }
        public void setPodIP(String podIP) { this.podIP = podIP; }
        public String getHostIP() { return hostIP; }
        public void setHostIP(String hostIP) { this.hostIP = hostIP; }
        public String getPhase() { return phase; }
        public void setPhase(String phase) { this.phase = phase; }
        public long getRunningTasks() { return runningTasks; }
        public void setRunningTasks(long runningTasks) { this.runningTasks = runningTasks; }
        public long getQueueLength() { return queueLength; }
        public void setQueueLength(long queueLength) { this.queueLength = queueLength; }
        public int getCpuUtilizationPercent() { return cpuUtilizationPercent; }
        public void setCpuUtilizationPercent(int cpuUtilizationPercent) { this.cpuUtilizationPercent = cpuUtilizationPercent; }
        public int getMemoryUtilizationPercent() { return memoryUtilizationPercent; }
        public void setMemoryUtilizationPercent(int memoryUtilizationPercent) { this.memoryUtilizationPercent = memoryUtilizationPercent; }
        public long getReadyTime() { return readyTime; }
        public void setReadyTime(long readyTime) { this.readyTime = readyTime; }
    }

    // ==================== Getter/Setter ====================

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getNamespace() { return namespace; }
    public void setNamespace(String namespace) { this.namespace = namespace; }
    public Map<String, String> getLabels() { return labels; }
    public Map<String, String> getAnnotations() { return annotations; }
    public String getUid() { return uid; }
    public void setUid(String uid) { this.uid = uid; }
    public String getResourceVersion() { return resourceVersion; }
    public void setResourceVersion(String resourceVersion) { this.resourceVersion = resourceVersion; }
    public long getCreationTimestamp() { return creationTimestamp; }
    public void setCreationTimestamp(long creationTimestamp) { this.creationTimestamp = creationTimestamp; }
    public Spec getSpec() { return spec; }
    public Status getStatus() { return status; }

    // ==================== 便捷方法 ====================

    /**
     * 添加标签
     */
    public void addLabel(String key, String value) {
        if (key != null && value != null) {
            labels.put(key, value);
        }
    }

    /**
     * 添加注解
     */
    public void addAnnotation(String key, String value) {
        if (key != null && value != null) {
            annotations.put(key, value);
        }
    }

    /**
     * 检查是否需要扩容
     */
    public boolean needsScaleUp() {
        if (!spec.autoScaling.isEnabled()) {
            return false;
        }
        if (status.currentReplicas >= spec.autoScaling.maxReplicas) {
            return false;
        }
        
        // 检查CPU使用率
        if (status.cpuUtilizationPercent >= spec.autoScaling.targetCPUUtilization) {
            return true;
        }
        
        // 检查内存使用率
        if (status.memoryUtilizationPercent >= spec.autoScaling.targetMemoryUtilization) {
            return true;
        }
        
        // 检查队列使用率
        if (status.queueUtilizationPercent >= spec.autoScaling.targetQueueUtilization) {
            return true;
        }
        
        return false;
    }

    /**
     * 检查是否需要缩容
     */
    public boolean needsScaleDown() {
        if (!spec.autoScaling.isEnabled()) {
            return false;
        }
        if (status.currentReplicas <= spec.autoScaling.minReplicas) {
            return false;
        }
        
        // 检查所有指标是否都远低于目标
        double cpuThreshold = spec.autoScaling.targetCPUUtilization * 0.5;
        double memoryThreshold = spec.autoScaling.targetMemoryUtilization * 0.5;
        double queueThreshold = spec.autoScaling.targetQueueUtilization * 0.5;
        
        return status.cpuUtilizationPercent < cpuThreshold
            && status.memoryUtilizationPercent < memoryThreshold
            && status.queueUtilizationPercent < queueThreshold;
    }

    /**
     * 计算期望副本数
     */
    public int calculateDesiredReplicas() {
        if (!spec.autoScaling.isEnabled()) {
            return spec.replicas;
        }
        
        int current = status.currentReplicas;
        int min = spec.autoScaling.minReplicas;
        int max = spec.autoScaling.maxReplicas;
        
        // 基于CPU计算
        double cpuRatio = (double) status.cpuUtilizationPercent / spec.autoScaling.targetCPUUtilization;
        int fromCPU = (int) Math.ceil(current * cpuRatio);
        
        // 基于队列计算
        double queueRatio = (double) status.queueUtilizationPercent / spec.autoScaling.targetQueueUtilization;
        int fromQueue = (int) Math.ceil(current * queueRatio);
        
        // 取最大值
        int desired = Math.max(fromCPU, fromQueue);
        
        // 限制在范围内
        desired = Math.max(min, Math.min(max, desired));
        
        return desired;
    }
}
