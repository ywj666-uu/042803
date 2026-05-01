package com.scheduler.dag.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * DAG事件总线
 * 
 * <p>管理事件的发布和订阅，支持同步和异步两种模式。</p>
 * 
 * <h3>特性：</h3>
 * <ul>
 *   <li>支持按类型订阅事件</li>
 *   <li>支持同步和异步事件处理</li>
 *   <li>支持事件过滤</li>
 *   <li>支持事件重放</li>
 *   <li>支持事件持久化（可选）</li>
 * </ul>
 */
public class DAGEventBus {
    private static final Logger logger = LoggerFactory.getLogger(DAGEventBus.class);

    /** 默认事件队列大小 */
    private static final int DEFAULT_QUEUE_SIZE = 10000;

    /** 默认异步线程数 */
    private static final int DEFAULT_THREAD_COUNT = 4;

    /** 单例实例 */
    private static volatile DAGEventBus instance;

    /** 事件发布者ID */
    private final String busId;

    /** 监听器注册表（按类型分组） */
    private final ConcurrentHashMap<DAGEventType, Set<DAGEventListener>> typeListeners = new ConcurrentHashMap<>();

    /** 全局监听器（监听所有类型） */
    private final Set<DAGEventListener> globalListeners = ConcurrentHashMap.newKeySet();

    /** 事件队列（用于异步处理） */
    private final BlockingQueue<DAGEvent> eventQueue;

    /** 异步执行器 */
    private final ExecutorService asyncExecutor;

    /** 调度执行器（用于定时任务） */
    private final ScheduledExecutorService scheduler;

    /** 运行标志 */
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** 事件计数器 */
    private final AtomicLong eventCount = new AtomicLong(0);

    /** 发布的事件历史（用于重放） */
    private final BlockingDeque<DAGEvent> eventHistory;

    /** 历史记录最大大小 */
    private final int maxHistorySize;

    // ==================== 单例访问 ====================

    /**
     * 获取单例实例
     */
    public static DAGEventBus getInstance() {
        if (instance == null) {
            synchronized (DAGEventBus.class) {
                if (instance == null) {
                    instance = new DAGEventBus();
                }
            }
        }
        return instance;
    }

    // ==================== 构造函数 ====================

    /**
     * 默认构造函数
     */
    public DAGEventBus() {
        this("default-bus", DEFAULT_QUEUE_SIZE, DEFAULT_THREAD_COUNT, 1000);
    }

    /**
     * 完整构造函数
     */
    public DAGEventBus(String busId, int queueSize, int threadCount, int maxHistorySize) {
        this.busId = busId != null ? busId : "default-bus";
        this.eventQueue = new LinkedBlockingQueue<>(queueSize);
        this.maxHistorySize = maxHistorySize;
        this.eventHistory = new LinkedBlockingDeque<>(maxHistorySize);

        // 创建异步执行器
        this.asyncExecutor = new ThreadPoolExecutor(
            threadCount, threadCount,
            0L, TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            r -> {
                Thread t = new Thread(r, busId + "-event-handler-" + System.currentTimeMillis());
                t.setDaemon(true);
                return t;
            }
        );

        // 创建调度器
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, busId + "-event-dispatcher");
            t.setDaemon(true);
            return t;
        });

        // 启动事件分发线程
        startDispatcher();

        logger.info("DAGEventBus '{}' created with queueSize={}, threadCount={}", busId, queueSize, threadCount);
    }

    /**
     * 启动事件分发线程
     */
    private void startDispatcher() {
        scheduler.scheduleWithFixedDelay(() -> {
            while (running.get()) {
                try {
                    DAGEvent event = eventQueue.poll(100, TimeUnit.MILLISECONDS);
                    if (event != null) {
                        dispatchAsync(event);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.error("Error in event dispatcher", e);
                }
            }
        }, 0, 10, TimeUnit.MILLISECONDS);
    }

    // ==================== 订阅 ====================

    /**
     * 订阅所有类型的事件
     */
    public void subscribe(DAGEventListener listener) {
        if (listener == null) return;
        EnumSet<DAGEventType> types = listener.getInterestTypes();
        if (types == null || types.isEmpty()) {
            // 全局监听器
            globalListeners.add(listener);
            logger.debug("Subscribed global listener: {}", listener.getName());
        } else {
            // 按类型订阅
            for (DAGEventType type : types) {
                typeListeners.computeIfAbsent(type, k -> ConcurrentHashMap.newKeySet()).add(listener);
            }
            logger.debug("Subscribed listener {} for types: {}", listener.getName(), types);
        }
    }

    /**
     * 订阅指定类型的事件
     */
    public void subscribe(DAGEventType type, Consumer<DAGEvent> handler) {
        if (type == null || handler == null) return;
        DAGEventListener listener = new DAGEventListener() {
            @Override
            public void onEvent(DAGEvent event) {
                handler.accept(event);
            }

            @Override
            public EnumSet<DAGEventType> getInterestTypes() {
                return EnumSet.of(type);
            }

            @Override
            public String getName() {
                return "Anonymous-" + type;
            }
        };
        subscribe(listener);
    }

    /**
     * 取消订阅
     */
    public void unsubscribe(DAGEventListener listener) {
        if (listener == null) return;
        globalListeners.remove(listener);
        for (Set<DAGEventListener> listeners : typeListeners.values()) {
            listeners.remove(listener);
        }
        logger.debug("Unsubscribed listener: {}", listener.getName());
    }

    // ==================== 发布 ====================

    /**
     * 发布事件（同步）
     * 
     * <p>事件会立即分发给所有感兴趣的监听器。</p>
     */
    public void publish(DAGEvent event) {
        if (event == null || !running.get()) return;

        // 记录事件
        recordEvent(event);
        eventCount.incrementAndGet();

        // 同步分发
        dispatchSync(event);
    }

    /**
     * 发布事件（异步）
     * 
     * <p>事件会放入队列，由后台线程异步分发。</p>
     */
    public void publishAsync(DAGEvent event) {
        if (event == null || !running.get()) return;

        // 记录事件
        recordEvent(event);
        eventCount.incrementAndGet();

        // 放入队列
        boolean offered = eventQueue.offer(event);
        if (!offered) {
            logger.warn("Event queue full, dropping event: {}", event);
        }
    }

    /**
     * 记录事件到历史
     */
    private void recordEvent(DAGEvent event) {
        while (!eventHistory.offerLast(event)) {
            // 队列满了，移除最老的事件
            eventHistory.pollFirst();
        }
    }

    // ==================== 分发 ====================

    /**
     * 同步分发事件
     */
    private void dispatchSync(DAGEvent event) {
        // 先通知全局监听器
        for (DAGEventListener listener : globalListeners) {
            if (listener.isInterested(event)) {
                try {
                    listener.onEvent(event);
                } catch (Exception e) {
                    logger.error("Error in listener {} for event {}", listener.getName(), event, e);
                }
            }
        }

        // 再通知类型监听器
        Set<DAGEventListener> typeListenerSet = typeListeners.get(event.getType());
        if (typeListenerSet != null) {
            for (DAGEventListener listener : typeListenerSet) {
                if (listener.isInterested(event)) {
                    try {
                        listener.onEvent(event);
                    } catch (Exception e) {
                        logger.error("Error in listener {} for event {}", listener.getName(), event, e);
                    }
                }
            }
        }
    }

    /**
     * 异步分发事件
     */
    private void dispatchAsync(DAGEvent event) {
        // 收集需要通知的监听器
        List<DAGEventListener> toNotify = new ArrayList<>();

        // 全局监听器
        for (DAGEventListener listener : globalListeners) {
            if (listener.isInterested(event)) {
                toNotify.add(listener);
            }
        }

        // 类型监听器
        Set<DAGEventListener> typeListenerSet = typeListeners.get(event.getType());
        if (typeListenerSet != null) {
            for (DAGEventListener listener : typeListenerSet) {
                if (listener.isInterested(event)) {
                    toNotify.add(listener);
                }
            }
        }

        // 分发到每个监听器
        for (DAGEventListener listener : toNotify) {
            if (listener.isAsync()) {
                // 异步处理
                asyncExecutor.submit(() -> {
                    try {
                        listener.onEvent(event);
                    } catch (Exception e) {
                        logger.error("Error in async listener {} for event {}", listener.getName(), event, e);
                    }
                });
            } else {
                // 同步处理
                try {
                    listener.onEvent(event);
                } catch (Exception e) {
                    logger.error("Error in listener {} for event {}", listener.getName(), event, e);
                }
            }
        }
    }

    // ==================== 事件重放 ====================

    /**
     * 重放历史事件
     *
     * @param consumer 事件消费者
     * @param fromSequence 从指定顺序号开始（不含），为null表示从最早开始
     * @return 重放的事件数量
     */
    public int replayHistory(Consumer<DAGEvent> consumer, Long fromSequence) {
        if (consumer == null) return 0;

        int count = 0;
        for (DAGEvent event : eventHistory) {
            if (fromSequence == null || event.getSequence() > fromSequence) {
                consumer.accept(event);
                count++;
            }
        }
        return count;
    }

    /**
     * 重放指定DAG的历史事件
     */
    public int replayHistoryForDag(String dagId, Consumer<DAGEvent> consumer) {
        if (dagId == null || consumer == null) return 0;

        int count = 0;
        for (DAGEvent event : eventHistory) {
            if (dagId.equals(event.getDagId())) {
                consumer.accept(event);
                count++;
            }
        }
        return count;
    }

    // ==================== 统计 ====================

    /**
     * 获取总事件数
     */
    public long getEventCount() {
        return eventCount.get();
    }

    /**
     * 获取队列中等待的事件数
     */
    public int getQueuedEventCount() {
        return eventQueue.size();
    }

    /**
     * 获取历史事件数
     */
    public int getHistorySize() {
        return eventHistory.size();
    }

    /**
     * 获取监听器数量
     */
    public int getListenerCount() {
        int count = globalListeners.size();
        for (Set<DAGEventListener> listeners : typeListeners.values()) {
            count += listeners.size();
        }
        return count;
    }

    /**
     * 获取统计信息
     */
    public EventBusStats getStats() {
        return new EventBusStats(
            busId,
            running.get(),
            eventCount.get(),
            eventQueue.size(),
            eventHistory.size(),
            getListenerCount()
        );
    }

    // ==================== 生命周期 ====================

    /**
     * 关闭事件总线
     */
    public void shutdown() {
        if (running.compareAndSet(true, false)) {
            scheduler.shutdown();
            asyncExecutor.shutdown();
            try {
                scheduler.awaitTermination(5, TimeUnit.SECONDS);
                asyncExecutor.awaitTermination(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            logger.info("DAGEventBus '{}' shutdown", busId);
        }
    }

    /**
     * 检查是否运行中
     */
    public boolean isRunning() {
        return running.get();
    }

    // ==================== Getter ====================

    public String getBusId() { return busId; }

    // ==================== 统计信息类 ====================

    /**
     * 事件总线统计
     */
    public static class EventBusStats {
        private final String busId;
        private final boolean running;
        private final long totalEvents;
        private final int queuedEvents;
        private final int historySize;
        private final int listenerCount;

        public EventBusStats(String busId, boolean running, long totalEvents,
                             int queuedEvents, int historySize, int listenerCount) {
            this.busId = busId;
            this.running = running;
            this.totalEvents = totalEvents;
            this.queuedEvents = queuedEvents;
            this.historySize = historySize;
            this.listenerCount = listenerCount;
        }

        public String getBusId() { return busId; }
        public boolean isRunning() { return running; }
        public long getTotalEvents() { return totalEvents; }
        public int getQueuedEvents() { return queuedEvents; }
        public int getHistorySize() { return historySize; }
        public int getListenerCount() { return listenerCount; }

        @Override
        public String toString() {
            return "EventBusStats{" +
                    "busId='" + busId + '\'' +
                    ", running=" + running +
                    ", totalEvents=" + totalEvents +
                    ", queuedEvents=" + queuedEvents +
                    ", historySize=" + historySize +
                    ", listenerCount=" + listenerCount +
                    '}';
        }
    }
}
