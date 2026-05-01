package com.scheduler.examples;

import com.scheduler.dag.DAGNode;
import com.scheduler.dag.EnhancedDAGGraph;
import com.scheduler.dag.event.DAGEvent;
import com.scheduler.dag.event.DAGEventListener;
import com.scheduler.dag.event.DAGEventBus;
import com.scheduler.dag.event.DAGEventType;
import com.scheduler.dag.lock.SegmentedLock;
import com.scheduler.dag.store.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 增强版DAG并发性能演示
 * 
 * <p>演示以下特性：</p>
 * <ul>
 *   <li>1. 分段锁 vs 全局锁：并发性能对比</li>
 *   <li>2. 实时环检测：addDependency时立即拦截环路</li>
 *   <li>3. 事件驱动架构：监听DAG状态变更事件</li>
 *   <li>4. 状态持久化：DAG定义和运行时状态的保存/恢复</li>
 * </ul>
 */
public class EnhancedDAGConcurrencyDemo {
    private static final Logger logger = LoggerFactory.getLogger(EnhancedDAGConcurrencyDemo.class);

    /** 并发线程数 */
    private static final int CONCURRENT_THREADS = 50;

    /** 每个线程操作次数 */
    private static final int OPERATIONS_PER_THREAD = 100;

    /** 节点数量 */
    private static final int NODE_COUNT = 100;

    public static void main(String[] args) {
        logger.info("=== Enhanced DAG Concurrency Demo Starting ===");
        logger.info("Today's date: 2026-05-01");

        try {
            // 演示1：分段锁性能测试
            demoSegmentedLockPerformance();

            // 演示2：实时环检测
            demoRealTimeCycleDetection();

            // 演示3：事件驱动架构
            demoEventDrivenArchitecture();

            // 演示4：状态持久化
            demoStatePersistence();

            // 演示5：高并发DAG构建
            demoHighConcurrentDAGConstruction();

            logger.info("=== Enhanced DAG Concurrency Demo Completed ===");

        } catch (Exception e) {
            logger.error("Demo failed", e);
        }
    }

    // ==================== 演示1：分段锁性能测试 ====================

    private static void demoSegmentedLockPerformance() throws Exception {
        logger.info("\n=== Demo 1: Segmented Lock Performance ===");

        int threadCount = 20;
        int operationsPerThread = 1000;

        // 测试分段锁
        logger.info("\n--- Testing SegmentedLock (16 segments) ---");
        SegmentedLock segmentedLock = new SegmentedLock(16);
        long segmentedTime = testLockPerformance(segmentedLock, threadCount, operationsPerThread);
        logger.info("SegmentedLock: {} operations in {} ms", 
            threadCount * operationsPerThread, segmentedTime);
        logger.info("Throughput: {}.2f ops/ms", 
            (double) threadCount * operationsPerThread / segmentedTime);

        // 测试不同分段数
        logger.info("\n--- Testing Different Segment Counts ---");
        int[] segmentCounts = {1, 4, 8, 16, 32, 64};
        for (int segments : segmentCounts) {
            SegmentedLock lock = new SegmentedLock(segments);
            long time = testLockPerformance(lock, threadCount, operationsPerThread);
            logger.info("Segments={}: {} ms", segments, time);
        }
    }

    private static long testLockPerformance(SegmentedLock lock, int threadCount, int operationsPerThread) 
            throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch endLatch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    for (int j = 0; j < operationsPerThread; j++) {
                        // 使用不同的key，模拟不同节点
                        String key = "node-" + (threadId * 100 + j);
                        
                        // 交替执行读和写
                        if (j % 2 == 0) {
                            // 读操作
                            try (SegmentedLock.LockHandle h = lock.readLock(key)) {
                                // 模拟读取
                                Thread.yield();
                            }
                        } else {
                            // 写操作
                            try (SegmentedLock.LockHandle h = lock.writeLock(key)) {
                                // 模拟写入
                                Thread.yield();
                            }
                        }
                        successCount.incrementAndGet();
                    }
                } catch (Exception e) {
                    logger.error("Thread error", e);
                } finally {
                    endLatch.countDown();
                }
            });
        }

        // 开始
        startLatch.countDown();
        endLatch.await();
        executor.shutdown();

        long endTime = System.currentTimeMillis();
        return endTime - startTime;
    }

    // ==================== 演示2：实时环检测 ====================

    private static void demoRealTimeCycleDetection() {
        logger.info("\n=== Demo 2: Real-time Cycle Detection ===");

        // 创建DAG
        EnhancedDAGGraph graph = new EnhancedDAGGraph("cycle-demo", "Cycle Detection Demo");

        // 添加节点
        logger.info("\n--- Adding Nodes ---");
        for (int i = 1; i <= 4; i++) {
            DAGNode node = DAGNode.builder("node-" + i)
                .name("Node " + i)
                .build();
            graph.addNode(node);
            logger.info("Added: node-{}", i);
        }

        // 添加正常依赖
        logger.info("\n--- Adding Valid Dependencies ---");
        try {
            graph.addDependency("node-1", "node-2");
            logger.info("Added dependency: node-1 -> node-2");
            
            graph.addDependency("node-2", "node-3");
            logger.info("Added dependency: node-2 -> node-3");
            
            graph.addDependency("node-3", "node-4");
            logger.info("Added dependency: node-3 -> node-4");
            
        } catch (EnhancedDAGGraph.CycleDetectedException e) {
            logger.error("Unexpected cycle detected: {}", e.getMessage());
        }

        // 验证拓扑排序
        logger.info("\n--- Topological Sort ---");
        try {
            List<String> order = graph.topologicalSort();
            logger.info("Valid DAG, topological order: {}", order);
        } catch (Exception e) {
            logger.error("Topological sort failed: {}", e.getMessage());
        }

        // 尝试添加会形成环的依赖
        logger.info("\n--- Attempting to Add Cyclic Dependency ---");
        try {
            // 这会形成环：node-1 -> node-2 -> node-3 -> node-4 -> node-1
            graph.addDependency("node-4", "node-1");
            logger.error("ERROR: Should have thrown CycleDetectedException!");
        } catch (EnhancedDAGGraph.CycleDetectedException e) {
            logger.info("SUCCESS: Cycle detected immediately!");
            logger.info("Exception message: {}", e.getMessage());
        }

        // 再试另一个环
        logger.info("\n--- Testing Another Cyclic Scenario ---");
        try {
            // 创建新DAG测试
            EnhancedDAGGraph graph2 = new EnhancedDAGGraph("cycle-demo-2", "Cycle Test 2");
            graph2.addNode(DAGNode.builder("A").name("A").build());
            graph2.addNode(DAGNode.builder("B").name("B").build());
            graph2.addNode(DAGNode.builder("C").name("C").build());
            graph2.addNode(DAGNode.builder("D").name("D").build());

            // 正常依赖
            graph2.addDependency("A", "B");
            graph2.addDependency("B", "C");
            graph2.addDependency("A", "D");

            // 尝试添加 C -> A，形成环 A->B->C->A
            logger.info("Trying to add: C -> A (should form cycle A->B->C->A)");
            graph2.addDependency("C", "A");
            logger.error("ERROR: Should have thrown!");

        } catch (EnhancedDAGGraph.CycleDetectedException e) {
            logger.info("SUCCESS: Cycle detected: {}", e.getMessage());
        }

        // 尝试添加 C -> D，这应该是合法的
        logger.info("\n--- Testing Valid Dependency ---");
        try {
            EnhancedDAGGraph graph3 = new EnhancedDAGGraph("valid-demo", "Valid DAG Test");
            graph3.addNode(DAGNode.builder("A").name("A").build());
            graph3.addNode(DAGNode.builder("B").name("B").build());
            graph3.addNode(DAGNode.builder("C").name("C").build());
            graph3.addNode(DAGNode.builder("D").name("D").build());

            graph3.addDependency("A", "B");
            graph3.addDependency("B", "C");
            graph3.addDependency("A", "D");
            
            // 这是合法的：C -> D
            graph3.addDependency("C", "D");
            logger.info("SUCCESS: Valid dependency C->D added");
            
            // 验证拓扑排序
            List<String> order = graph3.topologicalSort();
            logger.info("Topological order: {}", order);
            
        } catch (Exception e) {
            logger.error("Unexpected error: {}", e.getMessage());
        }
    }

    // ==================== 演示3：事件驱动架构 ====================

    private static void demoEventDrivenArchitecture() throws Exception {
        logger.info("\n=== Demo 3: Event-Driven Architecture ===");

        DAGEventBus eventBus = DAGEventBus.getInstance();

        // 创建事件计数器
        AtomicInteger totalEvents = new AtomicInteger(0);
        AtomicInteger nodeEvents = new AtomicInteger(0);
        AtomicInteger dependencyEvents = new AtomicInteger(0);
        AtomicInteger cycleEvents = new AtomicInteger(0);

        // 注册全局监听器
        DAGEventListener globalListener = new DAGEventListener() {
            @Override
            public void onEvent(DAGEvent event) {
                totalEvents.incrementAndGet();
                logger.debug("[Global] Event: {} - {}", event.getType(), event.getEventId());
            }

            @Override
            public String getName() {
                return "GlobalListener";
            }
        };
        eventBus.subscribe(globalListener);

        // 注册节点事件监听器
        DAGEventListener nodeListener = new DAGEventListener() {
            @Override
            public void onEvent(DAGEvent event) {
                nodeEvents.incrementAndGet();
                logger.info("[NodeEvent] {}: node={}, dag={}", 
                    event.getType(), event.getNodeId(), event.getDagId());
            }

            @Override
            public EnumSet<DAGEventType> getInterestTypes() {
                return EnumSet.of(
                    DAGEventType.DEFINITION_CREATED,
                    DAGEventType.DEFINITION_UPDATED,
                    DAGEventType.NODE_READY,
                    DAGEventType.NODE_STARTED,
                    DAGEventType.NODE_SUCCEEDED
                );
            }

            @Override
            public String getName() {
                return "NodeListener";
            }
        };
        eventBus.subscribe(nodeListener);

        // 注册依赖事件监听器
        DAGEventListener dependencyListener = new DAGEventListener() {
            @Override
            public void onEvent(DAGEvent event) {
                dependencyEvents.incrementAndGet();
                String from = event.getAttribute("fromNode");
                String to = event.getAttribute("toNode");
                logger.info("[DependencyEvent] {}: {} -> {}", event.getType(), from, to);
            }

            @Override
            public EnumSet<DAGEventType> getInterestTypes() {
                return EnumSet.of(
                    DAGEventType.DEPENDENCY_ADDED,
                    DAGEventType.DEPENDENCY_REMOVED,
                    DAGEventType.DEPENDENCY_SATISFIED
                );
            }

            @Override
            public String getName() {
                return "DependencyListener";
            }
        };
        eventBus.subscribe(dependencyListener);

        // 注册环检测监听器
        DAGEventListener cycleListener = new DAGEventListener() {
            @Override
            public void onEvent(DAGEvent event) {
                cycleEvents.incrementAndGet();
                logger.warn("[CycleEvent] DETECTED! - {}", event.getErrorMessage());
            }

            @Override
            public EnumSet<DAGEventType> getInterestTypes() {
                return EnumSet.of(DAGEventType.CYCLE_DETECTED);
            }

            @Override
            public String getName() {
                return "CycleListener";
            }
        };
        eventBus.subscribe(cycleListener);

        logger.info("\n--- Creating DAG and Triggering Events ---");

        // 创建DAG，这会触发事件
        EnhancedDAGGraph graph = new EnhancedDAGGraph("event-demo", "Event Driven Demo");

        // 添加节点
        for (int i = 1; i <= 3; i++) {
            graph.addNode(DAGNode.builder("node-" + i).name("Node " + i).build());
        }

        // 添加依赖
        graph.addDependency("node-1", "node-2");
        graph.addDependency("node-2", "node-3");

        // 尝试添加环（会触发CYCLE_DETECTED事件）
        try {
            graph.addDependency("node-3", "node-1");
        } catch (EnhancedDAGGraph.CycleDetectedException e) {
            // 预期
        }

        // 等待异步事件处理
        Thread.sleep(500);

        logger.info("\n--- Event Statistics ---");
        logger.info("Total events: {}", totalEvents.get());
        logger.info("Node events: {}", nodeEvents.get());
        logger.info("Dependency events: {}", dependencyEvents.get());
        logger.info("Cycle events: {}", cycleEvents.get());

        // 查看事件总线统计
        DAGEventBus.EventBusStats stats = eventBus.getStats();
        logger.info("\nEventBus Stats: {}", stats);

        // 重放事件历史
        logger.info("\n--- Replaying Event History ---");
        int replayed = eventBus.replayHistory(event -> {
            logger.info("  Replayed: {} - {}", event.getType(), event.getEventId());
        }, null);
        logger.info("Replayed {} events", replayed);

        // 清理：取消订阅
        eventBus.unsubscribe(globalListener);
        eventBus.unsubscribe(nodeListener);
        eventBus.unsubscribe(dependencyListener);
        eventBus.unsubscribe(cycleListener);
    }

    // ==================== 演示4：状态持久化 ====================

    private static void demoStatePersistence() {
        logger.info("\n=== Demo 4: State Persistence ===");

        // 创建内存存储
        MemoryDAGStateStore store = new MemoryDAGStateStore(8);

        logger.info("\n--- Saving DAG Definition ---");

        // 创建DAG定义
        DAGDefinition definition = new DAGDefinition(
            "etl-pipeline",
            "ETL Processing Pipeline",
            "Daily ETL pipeline for data processing",
            "system"
        );

        // 添加节点定义
        DAGDefinition.NodeDefinition extract = new DAGDefinition.NodeDefinition(
            "extract", "Data Extraction", "Extract from source databases",
            "task", "jdbc-extract", null, 3, 60000
        );
        DAGDefinition.NodeDefinition transform = new DAGDefinition.NodeDefinition(
            "transform", "Data Transformation", "Transform and clean data",
            "task", "spark-transform", null, 2, 120000
        );
        DAGDefinition.NodeDefinition validate = new DAGDefinition.NodeDefinition(
            "validate", "Data Validation", "Validate data integrity",
            "task", "data-validate", null, 1, 30000
        );
        DAGDefinition.NodeDefinition load = new DAGDefinition.NodeDefinition(
            "load", "Data Loading", "Load to target warehouse",
            "task", "jdbc-load", null, 2, 60000
        );

        definition.addNode(extract);
        definition.addNode(transform);
        definition.addNode(validate);
        definition.addNode(load);

        // 添加依赖
        definition.addDependency("extract", "transform");
        definition.addDependency("extract", "validate");
        definition.addDependency("transform", "load");
        definition.addDependency("validate", "load");

        // 保存定义
        store.saveDefinition(definition);
        logger.info("Saved DAG definition: {}", definition.getDagId());
        logger.info("Node count: {}", definition.getNodeCount());
        logger.info("Start nodes: {}", definition.getStartNodes());
        logger.info("End nodes: {}", definition.getEndNodes());

        // 从定义创建EnhancedDAGGraph
        logger.info("\n--- Creating EnhancedDAGGraph from Definition ---");
        EnhancedDAGGraph graph = EnhancedDAGGraph.fromDefinition(definition);
        logger.info("Created EnhancedDAGGraph: {}", graph.getName());
        logger.info("Validation result: {}", graph.validate() ? "PASSED" : "FAILED");

        // 拓扑排序
        List<String> order = graph.topologicalSort();
        logger.info("Topological order: {}", order);

        // 保存运行时状态
        logger.info("\n--- Saving Runtime State ---");
        String executionId = "exec-" + System.currentTimeMillis();
        DAGRuntimeState runtimeState = DAGRuntimeState.fromDefinition(definition, executionId);
        runtimeState.setStatus(DAGRuntimeState.ExecutionStatus.RUNNING);
        runtimeState.markNodeRunning("extract");

        store.saveRuntimeState(runtimeState);
        logger.info("Saved runtime state: {}", executionId);

        // 模拟执行进度
        runtimeState.markNodeSucceeded("extract", "Extracted 10000 records");
        runtimeState.decrementInDegree("transform");
        runtimeState.decrementInDegree("validate");
        runtimeState.markNodeReady("transform");
        runtimeState.markNodeReady("validate");
        store.saveRuntimeState(runtimeState);

        // 从存储读取
        logger.info("\n--- Reading from Store ---");
        DAGDefinition loadedDefinition = store.getDefinition("etl-pipeline");
        logger.info("Loaded definition: {} (nodes: {})", 
            loadedDefinition.getDagId(), loadedDefinition.getNodeCount());

        DAGRuntimeState loadedState = store.getRuntimeState(executionId);
        logger.info("Loaded runtime state: {} (status: {})", 
            loadedState.getExecutionId(), loadedState.getStatus());
        logger.info("  Completed nodes: {}", loadedState.getCompletedNodes());
        logger.info("  Node states: {}", loadedState.getNodeStates().keySet());

        // 统计
        logger.info("\n--- Store Statistics ---");
        logger.info("Definition count: {}", store.getDefinitionCount());
        logger.info("Runtime state count: {}", store.getRuntimeStateCount());
        logger.info("Running executions: {}", store.getRunningExecutionIds());

        // 清理
        store.close();
    }

    // ==================== 演示5：高并发DAG构建 ====================

    private static void demoHighConcurrentDAGConstruction() throws Exception {
        logger.info("\n=== Demo 5: High Concurrent DAG Construction ===");

        int threadCount = 30;
        int nodesPerThread = 20;

        logger.info("Concurrent threads: {}", threadCount);
        logger.info("Nodes per thread: {}", nodesPerThread);
        logger.info("Estimated total nodes: {}", threadCount * nodesPerThread);

        // 创建共享的EnhancedDAGGraph
        EnhancedDAGGraph sharedGraph = new EnhancedDAGGraph("concurrent-dag", "Concurrent DAG Demo");

        // 预添加一些基础节点
        for (int i = 0; i < 10; i++) {
            sharedGraph.addNode(DAGNode.builder("base-" + i).name("Base " + i).build());
        }

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch endLatch = new CountDownLatch(threadCount);

        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        AtomicInteger cycleDetectedCount = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    String prefix = "t" + threadId + "-";

                    // 每个线程创建自己的节点链
                    String[] nodeIds = new String[nodesPerThread];
                    for (int i = 0; i < nodesPerThread; i++) {
                        nodeIds[i] = prefix + "node-" + i;
                        DAGNode node = DAGNode.builder(nodeIds[i])
                            .name(prefix + "Node " + i)
                            .build();
                        sharedGraph.addNode(node);
                        successCount.incrementAndGet();
                    }

                    // 创建依赖链：node-0 -> node-1 -> ... -> node-N
                    for (int i = 0; i < nodesPerThread - 1; i++) {
                        try {
                            sharedGraph.addDependency(nodeIds[i], nodeIds[i + 1]);
                            successCount.incrementAndGet();
                        } catch (EnhancedDAGGraph.CycleDetectedException e) {
                            // 理论上不应该发生，因为是线性链
                            cycleDetectedCount.incrementAndGet();
                            logger.warn("Unexpected cycle: {}", e.getMessage());
                        }
                    }

                    // 随机添加一些依赖到基础节点
                    Random random = new Random();
                    for (int i = 0; i < 3; i++) {
                        int baseIdx = random.nextInt(10);
                        int nodeIdx = random.nextInt(nodesPerThread);
                        try {
                            sharedGraph.addDependency("base-" + baseIdx, nodeIds[nodeIdx]);
                            successCount.incrementAndGet();
                        } catch (EnhancedDAGGraph.CycleDetectedException e) {
                            // 可能会发生，因为并发添加
                            cycleDetectedCount.incrementAndGet();
                        }
                    }

                } catch (Exception e) {
                    failureCount.incrementAndGet();
                    logger.error("Thread error", e);
                } finally {
                    endLatch.countDown();
                }
            });
        }

        // 开始并发构建
        logger.info("\n--- Starting Concurrent DAG Construction ---");
        startLatch.countDown();
        endLatch.await();
        executor.shutdown();

        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;

        logger.info("\n--- Concurrent Construction Results ---");
        logger.info("Duration: {} ms", duration);
        logger.info("Successful operations: {}", successCount.get());
        logger.info("Failed operations: {}", failureCount.get());
        logger.info("Cycle detections: {}", cycleDetectedCount.get());
        logger.info("Final node count: {}", sharedGraph.getNodeCount());
        logger.info("Throughput: {}.2f ops/ms", (double) successCount.get() / duration);

        // 验证DAG
        logger.info("\n--- Validating Final DAG ---");
        try {
            boolean valid = sharedGraph.validate();
            logger.info("DAG validation: {}", valid ? "PASSED" : "FAILED");
            if (valid) {
                List<String> order = sharedGraph.topologicalSort();
                logger.info("Topological sort: {} nodes", order.size());
            }
        } catch (Exception e) {
            logger.warn("DAG has cycles: {}", e.getMessage());
        }

        // 统计
        EnhancedDAGGraph.DAGStats stats = sharedGraph.getStats();
        logger.info("DAG Stats: {}", stats);
    }
}
