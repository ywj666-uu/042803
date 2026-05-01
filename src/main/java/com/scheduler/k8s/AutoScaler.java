package com.scheduler.k8s;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 自动伸缩器
 * 
 * <p>根据资源使用情况自动调整调度器实例数量，特性：</p>
 * <ul>
 *   <li>基于CPU使用率自动伸缩</li>
 *   <li>基于内存使用率自动伸缩</li>
 *   <li>基于队列长度自动伸缩</li>
 *   <li>支持伸缩冷却时间</li>
 *   <li>支持最小/最大副本数限制</li>
 * </ul>
 */
public class AutoScaler {
    private static final Logger logger = LoggerFactory.getLogger(AutoScaler.class);

    /** 伸缩器名称 */
    private final String name;

    /** 目标调度器CRD */
    private final SchedulerCRD crd;

    /** 是否启用 */
    private final AtomicBoolean enabled = new AtomicBoolean(false);

    /** 调度执行器 */
    private ScheduledExecutorService scheduler;

    /** 检查间隔（秒） */
    private final long checkIntervalSeconds;

    /** 上次扩容时间 */
    private final AtomicLong lastScaleUpTime = new AtomicLong(0);

    /** 上次缩容时间 */
    private final AtomicLong lastScaleDownTime = new AtomicLong(0);

    /** 伸缩事件监听器 */
    private ScaleListener listener;

    /**
     * 伸缩事件监听器
     */
    @FunctionalInterface
    public interface ScaleListener {
        /**
         * 当需要伸缩时调用
         *
         * @param event 伸缩事件
         */
        void onScaleEvent(ScaleEvent event);
    }

    /**
     * 伸缩事件
     */
    public static class ScaleEvent {
        /** 类型 */
        private final ScaleType type;
        
        /** 当前副本数 */
        private final int currentReplicas;
        
        /** 目标副本数 */
        private final int desiredReplicas;
        
        /** 原因 */
        private final String reason;
        
        /** 指标数据 */
        private final MetricsSnapshot metrics;

        public ScaleEvent(ScaleType type, int currentReplicas, int desiredReplicas,
                         String reason, MetricsSnapshot metrics) {
            this.type = type;
            this.currentReplicas = currentReplicas;
            this.desiredReplicas = desiredReplicas;
            this.reason = reason;
            this.metrics = metrics;
        }

        public ScaleType getType() { return type; }
        public int getCurrentReplicas() { return currentReplicas; }
        public int getDesiredReplicas() { return desiredReplicas; }
        public String getReason() { return reason; }
        public MetricsSnapshot getMetrics() { return metrics; }

        @Override
        public String toString() {
            return "ScaleEvent{" +
                    "type=" + type +
                    ", current=" + currentReplicas +
                    ", desired=" + desiredReplicas +
                    ", reason='" + reason + '\'' +
                    '}';
        }
    }

    /**
     * 伸缩类型
     */
    public enum ScaleType {
        /** 扩容 */
        SCALE_UP,
        /** 缩容 */
        SCALE_DOWN,
        /** 无变化 */
        NO_SCALE
    }

    /**
     * 指标快照
     */
    public static class MetricsSnapshot {
        /** CPU使用率（百分比） */
        private final int cpuUtilization;
        
        /** 内存使用率（百分比） */
        private final int memoryUtilization;
        
        /** 队列长度 */
        private final long queueLength;
        
        /** 队列使用率（百分比） */
        private final int queueUtilization;
        
        /** 运行中任务数 */
        private final long runningTasks;
        
        /** 就绪副本数 */
        private final int readyReplicas;
        
        /** 当前副本数 */
        private final int currentReplicas;

        public MetricsSnapshot(int cpuUtilization, int memoryUtilization,
                              long queueLength, int queueUtilization,
                              long runningTasks, int readyReplicas, int currentReplicas) {
            this.cpuUtilization = cpuUtilization;
            this.memoryUtilization = memoryUtilization;
            this.queueLength = queueLength;
            this.queueUtilization = queueUtilization;
            this.runningTasks = runningTasks;
            this.readyReplicas = readyReplicas;
            this.currentReplicas = currentReplicas;
        }

        public int getCpuUtilization() { return cpuUtilization; }
        public int getMemoryUtilization() { return memoryUtilization; }
        public long getQueueLength() { return queueLength; }
        public int getQueueUtilization() { return queueUtilization; }
        public long getRunningTasks() { return runningTasks; }
        public int getReadyReplicas() { return readyReplicas; }
        public int getCurrentReplicas() { return currentReplicas; }

        @Override
        public String toString() {
            return "MetricsSnapshot{" +
                    "cpu=" + cpuUtilization + "%" +
                    ", memory=" + memoryUtilization + "%" +
                    ", queue=" + queueLength +
                    ", queueUtil=" + queueUtilization + "%" +
                    ", running=" + runningTasks +
                    ", ready=" + readyReplicas +
                    ", current=" + currentReplicas +
                    '}';
        }
    }

    /**
     * 构造函数
     *
     * @param name   伸缩器名称
     * @param crd    调度器CRD
     */
    public AutoScaler(String name, SchedulerCRD crd) {
        this(name, crd, 30); // 默认30秒检查一次
    }

    /**
     * 构造函数
     *
     * @param name                伸缩器名称
     * @param crd                 调度器CRD
     * @param checkIntervalSeconds 检查间隔（秒）
     */
    public AutoScaler(String name, SchedulerCRD crd, long checkIntervalSeconds) {
        this.name = name;
        this.crd = crd;
        this.checkIntervalSeconds = checkIntervalSeconds;
    }

    // ==================== 生命周期方法 ====================

    /**
     * 启动自动伸缩
     */
    public void start() {
        if (!enabled.compareAndSet(false, true)) {
            logger.warn("AutoScaler '{}' is already started", name);
            return;
        }

        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "autoscaler-" + name);
            t.setDaemon(true);
            return t;
        });

        // 定时检查
        scheduler.scheduleAtFixedRate(
            this::checkAndScale,
            checkIntervalSeconds,
            checkIntervalSeconds,
            TimeUnit.SECONDS
        );

        logger.info("AutoScaler '{}' started, check interval: {}s", name, checkIntervalSeconds);
    }

    /**
     * 停止自动伸缩
     */
    public void stop() {
        if (!enabled.compareAndSet(true, false)) {
            logger.warn("AutoScaler '{}' is already stopped", name);
            return;
        }

        if (scheduler != null && !scheduler.isShutdown()) {
            scheduler.shutdown();
            try {
                scheduler.awaitTermination(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        logger.info("AutoScaler '{}' stopped", name);
    }

    /**
     * 设置伸缩监听器
     */
    public void setScaleListener(ScaleListener listener) {
        this.listener = listener;
    }

    // ==================== 核心逻辑 ====================

    /**
     * 检查并执行伸缩
     */
    private void checkAndScale() {
        if (!enabled.get()) {
            return;
        }

        try {
            SchedulerCRD.AutoScaling config = crd.getSpec().getAutoScaling();
            if (!config.isEnabled()) {
                return;
            }

            // 获取当前指标
            MetricsSnapshot metrics = collectMetrics();
            if (metrics == null) {
                logger.debug("No metrics available, skipping scale check");
                return;
            }

            // 检查是否需要伸缩
            ScaleEvent event = evaluateScaling(metrics, config);
            
            if (event.getType() != ScaleType.NO_SCALE) {
                logger.info("Scale event detected: {}", event);
                
                // 通知监听器
                if (listener != null) {
                    listener.onScaleEvent(event);
                }
                
                // 更新时间
                if (event.getType() == ScaleType.SCALE_UP) {
                    lastScaleUpTime.set(System.currentTimeMillis());
                } else if (event.getType() == ScaleType.SCALE_DOWN) {
                    lastScaleDownTime.set(System.currentTimeMillis());
                }
            }

        } catch (Exception e) {
            logger.error("Error during scale check", e);
        }
    }

    /**
     * 评估是否需要伸缩
     */
    private ScaleEvent evaluateScaling(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        int currentReplicas = metrics.getCurrentReplicas();
        int minReplicas = config.getMinReplicas();
        int maxReplicas = config.getMaxReplicas();
        long now = System.currentTimeMillis();

        // 检查是否需要扩容
        if (shouldScaleUp(metrics, config)) {
            // 检查冷却时间
            long cooldownMs = config.getScaleUpCoolDownSeconds() * 1000L;
            if (now - lastScaleUpTime.get() < cooldownMs) {
                logger.debug("Scale up cooldown active, skipping");
                return new ScaleEvent(ScaleType.NO_SCALE, currentReplicas, currentReplicas,
                    "Scale up cooldown active", metrics);
            }

            // 计算目标副本数
            int desired = calculateDesiredReplicas(metrics, config);
            desired = Math.min(maxReplicas, Math.max(currentReplicas + 1, desired));

            if (desired > currentReplicas) {
                String reason = buildScaleUpReason(metrics, config);
                return new ScaleEvent(ScaleType.SCALE_UP, currentReplicas, desired, reason, metrics);
            }
        }

        // 检查是否需要缩容
        if (shouldScaleDown(metrics, config)) {
            // 检查冷却时间
            long cooldownMs = config.getScaleDownCoolDownSeconds() * 1000L;
            if (now - lastScaleDownTime.get() < cooldownMs) {
                logger.debug("Scale down cooldown active, skipping");
                return new ScaleEvent(ScaleType.NO_SCALE, currentReplicas, currentReplicas,
                    "Scale down cooldown active", metrics);
            }

            // 计算目标副本数
            int desired = calculateScaleDownReplicas(metrics, config);
            desired = Math.max(minReplicas, Math.min(currentReplicas - 1, desired));

            if (desired < currentReplicas) {
                String reason = buildScaleDownReason(metrics, config);
                return new ScaleEvent(ScaleType.SCALE_DOWN, currentReplicas, desired, reason, metrics);
            }
        }

        return new ScaleEvent(ScaleType.NO_SCALE, currentReplicas, currentReplicas,
            "No scaling needed", metrics);
    }

    /**
     * 检查是否需要扩容
     */
    private boolean shouldScaleUp(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        // 检查CPU
        if (metrics.getCpuUtilization() >= config.getTargetCPUUtilization()) {
            return true;
        }
        // 检查内存
        if (metrics.getMemoryUtilization() >= config.getTargetMemoryUtilization()) {
            return true;
        }
        // 检查队列
        if (metrics.getQueueUtilization() >= config.getTargetQueueUtilization()) {
            return true;
        }
        return false;
    }

    /**
     * 检查是否需要缩容
     */
    private boolean shouldScaleDown(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        // 只有当所有指标都远低于目标时才缩容
        double cpuThreshold = config.getTargetCPUUtilization() * 0.5;
        double memoryThreshold = config.getTargetMemoryUtilization() * 0.5;
        double queueThreshold = config.getTargetQueueUtilization() * 0.5;

        return metrics.getCpuUtilization() < cpuThreshold
            && metrics.getMemoryUtilization() < memoryThreshold
            && metrics.getQueueUtilization() < queueThreshold
            && metrics.getRunningTasks() == 0;
    }

    /**
     * 计算目标副本数（扩容）
     */
    private int calculateDesiredReplicas(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        int current = metrics.getCurrentReplicas();
        
        // 计算每个指标需要的副本数
        double cpuRatio = (double) metrics.getCpuUtilization() / config.getTargetCPUUtilization();
        int fromCPU = (int) Math.ceil(current * cpuRatio);
        
        double queueRatio = (double) metrics.getQueueUtilization() / config.getTargetQueueUtilization();
        int fromQueue = (int) Math.ceil(current * queueRatio);
        
        // 取最大值，至少加1
        int desired = Math.max(fromCPU, fromQueue);
        desired = Math.max(current + 1, desired);
        
        // 限制在范围内
        desired = Math.min(config.getMaxReplicas(), Math.max(config.getMinReplicas(), desired));
        
        return desired;
    }

    /**
     * 计算目标副本数（缩容）
     */
    private int calculateScaleDownReplicas(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        int current = metrics.getCurrentReplicas();
        int desired = current - 1;
        
        // 限制在范围内
        desired = Math.max(config.getMinReplicas(), desired);
        
        return desired;
    }

    /**
     * 构建扩容原因
     */
    private String buildScaleUpReason(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        List<String> reasons = new ArrayList<>();
        
        if (metrics.getCpuUtilization() >= config.getTargetCPUUtilization()) {
            reasons.add(String.format("CPU: %d%% >= %d%%",
                metrics.getCpuUtilization(), config.getTargetCPUUtilization()));
        }
        if (metrics.getMemoryUtilization() >= config.getTargetMemoryUtilization()) {
            reasons.add(String.format("Memory: %d%% >= %d%%",
                metrics.getMemoryUtilization(), config.getTargetMemoryUtilization()));
        }
        if (metrics.getQueueUtilization() >= config.getTargetQueueUtilization()) {
            reasons.add(String.format("Queue: %d%% >= %d%% (length: %d)",
                metrics.getQueueUtilization(), config.getTargetQueueUtilization(),
                metrics.getQueueLength()));
        }
        
        return String.join(", ", reasons);
    }

    /**
     * 构建缩容原因
     */
    private String buildScaleDownReason(MetricsSnapshot metrics, SchedulerCRD.AutoScaling config) {
        return String.format(
            "All metrics below threshold: CPU=%d%%, Memory=%d%%, Queue=%d%%, RunningTasks=%d",
            metrics.getCpuUtilization(), metrics.getMemoryUtilization(),
            metrics.getQueueUtilization(), metrics.getRunningTasks()
        );
    }

    /**
     * 收集指标（可重写此方法来实现实际的指标收集）
     */
    protected MetricsSnapshot collectMetrics() {
        // 默认从CRD状态获取
        SchedulerCRD.Status status = crd.getStatus();
        
        return new MetricsSnapshot(
            status.getCpuUtilizationPercent(),
            status.getMemoryUtilizationPercent(),
            status.getQueueLength(),
            status.getQueueUtilizationPercent(),
            status.getRunningTasks(),
            status.getReadyReplicas(),
            status.getCurrentReplicas()
        );
    }

    // ==================== Getter ====================

    public String getName() { return name; }
    public SchedulerCRD getCrd() { return crd; }
    public boolean isEnabled() { return enabled.get(); }
    public long getLastScaleUpTime() { return lastScaleUpTime.get(); }
    public long getLastScaleDownTime() { return lastScaleDownTime.get(); }

    /**
     * 手动触发一次检查
     */
    public void triggerCheck() {
        checkAndScale();
    }
}
