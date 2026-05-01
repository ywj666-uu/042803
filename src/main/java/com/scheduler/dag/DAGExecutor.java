package com.scheduler.dag;

import com.scheduler.kernel.Job;
import com.scheduler.kernel.JobExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * DAG执行器
 * 
 * <p>负责执行DAG图，特性：</p>
 * <ul>
 *   <li>并行执行：无依赖的节点并行执行</li>
 *   <li>依赖检查：只有所有依赖完成后才执行</li>
 *   <li>失败策略：失败节点导致后续节点被跳过</li>
 *   <li>重试机制：支持节点级别的重试</li>
 *   <li>异步执行：支持Future和回调</li>
 * </ul>
 * 
 * <p>执行示例：</p>
 * <pre>
 * DAGExecutor executor = new DAGExecutor(executorService);
 * 
 * // 同步执行
 * DAGResult result = executor.execute(dag);
 * 
 * // 异步执行
 * CompletableFuture<DAGResult> future = executor.executeAsync(dag);
 * 
 * // 带回调
 * executor.executeAsync(dag, 
 *     r -> System.out.println("Success: " + r),
 *     e -> System.out.println("Error: " + e));
 * </pre>
 */
public class DAGExecutor {
    private static final Logger logger = LoggerFactory.getLogger(DAGExecutor.class);

    /** 执行器服务 */
    private final ExecutorService executor;

    /** 是否是内部创建的执行器 */
    private final boolean internalExecutor;

    /** 读写锁 */
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 运行中的DAG */
    private final ConcurrentHashMap<String, RunningDAG> runningDAGs = new ConcurrentHashMap<>();

    /** 失败策略 */
    private FailureStrategy failureStrategy = FailureStrategy.SKIP_DEPENDENTS;

    /**
     * 失败策略
     */
    public enum FailureStrategy {
        /** 跳过依赖该节点的所有后续节点 */
        SKIP_DEPENDENTS,
        /** 继续执行其他不相关的节点 */
        CONTINUE,
        /** 立即取消整个DAG */
        CANCEL_ALL
    }

    /**
     * 默认构造函数（创建内部执行器）
     */
    public DAGExecutor() {
        this(Executors.newCachedThreadPool(), true);
    }

    /**
     * 构造函数
     *
     * @param executor 执行器服务
     */
    public DAGExecutor(ExecutorService executor) {
        this(executor, false);
    }

    /**
     * 构造函数
     */
    private DAGExecutor(ExecutorService executor, boolean internalExecutor) {
        this.executor = executor;
        this.internalExecutor = internalExecutor;
    }

    // ==================== 同步执行 ====================

    /**
     * 同步执行DAG
     *
     * @param dag DAG图
     * @return 执行结果
     */
    public DAGResult execute(DAGGraph dag) {
        return execute(dag, null);
    }

    /**
     * 同步执行DAG（带上下文）
     *
     * @param dag        DAG图
     * @param context    执行上下文
     * @return 执行结果
     */
    public DAGResult execute(DAGGraph dag, Map<String, Object> context) {
        try {
            return executeAsync(dag, context).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return DAGResult.cancelled(dag.getDagId(), "Interrupted");
        } catch (ExecutionException e) {
            return DAGResult.failed(dag.getDagId(), e.getCause());
        }
    }

    // ==================== 异步执行 ====================

    /**
     * 异步执行DAG
     *
     * @param dag DAG图
     * @return Future结果
     */
    public CompletableFuture<DAGResult> executeAsync(DAGGraph dag) {
        return executeAsync(dag, null);
    }

    /**
     * 异步执行DAG（带上下文）
     *
     * @param dag        DAG图
     * @param context    执行上下文
     * @return Future结果
     */
    public CompletableFuture<DAGResult> executeAsync(DAGGraph dag, Map<String, Object> context) {
        if (dag == null) {
            throw new IllegalArgumentException("DAG cannot be null");
        }

        // 验证DAG
        if (!dag.validate()) {
            return CompletableFuture.completedFuture(
                DAGResult.failed(dag.getDagId(), new IllegalArgumentException("DAG validation failed - cycle detected"))
            );
        }

        // 标记为运行中
        dag.markRunning();

        // 创建运行中DAG上下文
        RunningDAG runningDAG = new RunningDAG(dag, context);
        runningDAGs.put(dag.getDagId(), runningDAG);

        // 创建结果Future
        CompletableFuture<DAGResult> resultFuture = new CompletableFuture<>();

        // 异步执行
        executor.submit(() -> {
            try {
                DAGResult result = doExecute(runningDAG);
                resultFuture.complete(result);
            } catch (Exception e) {
                resultFuture.complete(DAGResult.failed(dag.getDagId(), e));
            } finally {
                runningDAGs.remove(dag.getDagId());
            }
        });

        return resultFuture;
    }

    /**
     * 异步执行DAG（带回调）
     *
     * @param dag           DAG图
     * @param successCallback 成功回调
     * @param failureCallback 失败回调
     */
    public void executeAsync(DAGGraph dag,
                             java.util.function.Consumer<DAGResult> successCallback,
                             java.util.function.Consumer<Throwable> failureCallback) {
        executeAsync(dag).whenComplete((result, throwable) -> {
            if (throwable != null && failureCallback != null) {
                failureCallback.accept(throwable);
            } else if (result != null && successCallback != null) {
                successCallback.accept(result);
            }
        });
    }

    // ==================== 执行核心逻辑 ====================

    /**
     * 执行DAG
     */
    private DAGResult doExecute(RunningDAG runningDAG) {
        DAGGraph dag = runningDAG.dag;
        Map<String, Object> context = runningDAG.context;
        Map<String, DAGNode> completedNodes = new ConcurrentHashMap<>();
        Map<String, Object> nodeResults = new ConcurrentHashMap<>();
        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicBoolean cancelled = new AtomicBoolean(false);

        logger.info("Starting DAG execution: {} ({})", dag.getName(), dag.getDagId());

        try {
            // 获取起始节点（入度为0的节点）
            List<String> startNodes = dag.getStartNodes();
            if (startNodes.isEmpty()) {
                return DAGResult.failed(dag.getDagId(), new IllegalArgumentException("No start nodes found"));
            }

            // 标记起始节点为就绪
            for (String nodeId : startNodes) {
                DAGNode node = dag.getNode(nodeId);
                if (node != null) {
                    node.markReady();
                }
            }

            // 使用CountDownLatch跟踪完成的节点
            int totalNodes = dag.getNodeCount();
            CountDownLatch completionLatch = new CountDownLatch(totalNodes);

            // 创建线程安全的就绪队列
            BlockingQueue<String> readyQueue = new LinkedBlockingQueue<>();
            readyQueue.addAll(startNodes);

            // 处理就绪节点
            while (!readyQueue.isEmpty() || completionLatch.getCount() > 0) {
                // 检查取消
                if (Thread.currentThread().isInterrupted() || cancelled.get()) {
                    // 取消所有未执行的节点
                    for (DAGNode node : dag.getNodes()) {
                        if (!node.isTerminal()) {
                            node.markCancelled();
                            completionLatch.countDown();
                        }
                    }
                    return DAGResult.cancelled(dag.getDagId(), "Cancelled");
                }

                // 检查失败策略
                if (failed.get() && failureStrategy == FailureStrategy.CANCEL_ALL) {
                    // 取消所有剩余节点
                    for (DAGNode node : dag.getNodes()) {
                        if (!node.isTerminal()) {
                            node.markSkipped("DAG failed, strategy: CANCEL_ALL");
                            completionLatch.countDown();
                        }
                    }
                    break;
                }

                // 获取就绪节点
                String nodeId = readyQueue.poll(100, TimeUnit.MILLISECONDS);
                if (nodeId == null) {
                    continue;
                }

                DAGNode node = dag.getNode(nodeId);
                if (node == null || node.isTerminal()) {
                    continue;
                }

                // 检查依赖是否满足
                if (!node.areDependenciesSatisfied(completedNodes)) {
                    // 检查是否有失败的依赖
                    boolean hasFailedDependency = false;
                    for (String depId : node.getDependencies()) {
                        DAGNode depNode = completedNodes.get(depId);
                        if (depNode != null && depNode.isFailed()) {
                            hasFailedDependency = true;
                            break;
                        }
                    }

                    if (hasFailedDependency && failureStrategy == FailureStrategy.SKIP_DEPENDENTS) {
                        // 跳过该节点
                        node.markSkipped("Dependency failed");
                        logger.warn("Skipping node {} due to failed dependency", nodeId);
                        completionLatch.countDown();
                    } else {
                        // 重新加入队列，稍后再试
                        readyQueue.offer(nodeId);
                    }
                    continue;
                }

                // 执行节点
                executeNode(node, dag, context, completedNodes, nodeResults,
                    failed, cancelled, completionLatch, readyQueue);
            }

            // 等待所有节点完成
            completionLatch.await();

            // 确定最终状态
            if (cancelled.get()) {
                dag.markCancelled();
                return DAGResult.cancelled(dag.getDagId(), "Cancelled");
            } else if (dag.areAllNodesSucceeded()) {
                dag.markSuccess();
                return DAGResult.success(dag.getDagId(), nodeResults);
            } else {
                dag.markFailed();
                return DAGResult.partialSuccess(dag.getDagId(), nodeResults);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            dag.markCancelled();
            return DAGResult.cancelled(dag.getDagId(), "Interrupted");
        } catch (Exception e) {
            logger.error("DAG execution failed: {}", dag.getDagId(), e);
            dag.markFailed();
            return DAGResult.failed(dag.getDagId(), e);
        }
    }

    /**
     * 执行单个节点
     */
    private void executeNode(DAGNode node, DAGGraph dag, Map<String, Object> context,
                             Map<String, DAGNode> completedNodes, Map<String, Object> nodeResults,
                             AtomicBoolean failed, AtomicBoolean cancelled,
                             CountDownLatch completionLatch, BlockingQueue<String> readyQueue) {
        // 标记为运行中
        node.markRunning();
        logger.info("Executing node: {} ({})", node.getName(), node.getNodeId());

        // 异步执行
        CompletableFuture.runAsync(() -> {
            try {
                // 检查重试
                while (node.canRetry() && !cancelled.get()) {
                    try {
                        // 获取任务
                        Job job = node.getJob();
                        if (job == null) {
                            // 没有任务，标记为成功
                            logger.warn("No job defined for node: {}", node.getNodeId());
                            node.markSuccess(null);
                            break;
                        }

                        // 创建执行上下文
                        JobExecutionContext execContext = new JobExecutionContext(
                            node.getJobDetail(),
                            null,
                            new Date(),
                            new Date(),
                            context != null ? new HashMap<>(context) : new HashMap<>(),
                            null,
                            0
                        );

                        // 传递依赖节点的结果
                        for (String depId : node.getDependencies()) {
                            Object depResult = nodeResults.get(depId);
                            if (depResult != null) {
                                execContext.put("dependency." + depId, depResult);
                            }
                        }

                        // 执行任务
                        job.execute(execContext);

                        // 标记为成功
                        Object result = execContext.get("result");
                        node.markSuccess(result);
                        nodeResults.put(node.getNodeId(), result);

                        logger.info("Node {} executed successfully", node.getNodeId());
                        break;

                    } catch (Exception e) {
                        node.incrementRetry();
                        logger.warn("Node {} execution failed, retry {}/{}",
                            node.getNodeId(), node.getRetryCount(), node.getMaxRetries(), e);

                        if (!node.canRetry()) {
                            // 标记为失败
                            node.markFailure(e);
                            failed.set(true);
                            logger.error("Node {} failed after {} retries",
                                node.getNodeId(), node.getRetryCount(), e);
                            break;
                        }
                    }
                }

            } finally {
                // 标记为已完成
                completedNodes.put(node.getNodeId(), node);
                completionLatch.countDown();

                // 触发后继节点
                for (String dependentId : node.getDependents()) {
                    DAGNode dependent = dag.getNode(dependentId);
                    if (dependent != null && !dependent.isTerminal()) {
                        dependent.markReady();
                        readyQueue.offer(dependentId);
                    }
                }
            }
        }, executor);
    }

    // ==================== 控制方法 ====================

    /**
     * 取消DAG执行
     */
    public boolean cancel(String dagId) {
        RunningDAG runningDAG = runningDAGs.get(dagId);
        if (runningDAG != null) {
            runningDAG.cancelled.set(true);
            runningDAG.dag.markCancelled();
            logger.info("Cancelled DAG: {}", dagId);
            return true;
        }
        return false;
    }

    /**
     * 检查DAG是否在运行
     */
    public boolean isRunning(String dagId) {
        return runningDAGs.containsKey(dagId);
    }

    /**
     * 获取运行中的DAG数量
     */
    public int getRunningCount() {
        return runningDAGs.size();
    }

    /**
     * 关闭执行器
     */
    public void shutdown() {
        if (internalExecutor && executor != null && !executor.isShutdown()) {
            executor.shutdown();
        }
    }

    // ==================== 配置方法 ====================

    public void setFailureStrategy(FailureStrategy strategy) {
        this.failureStrategy = strategy;
    }

    public FailureStrategy getFailureStrategy() {
        return failureStrategy;
    }

    // ==================== 内部类 ====================

    /**
     * 运行中DAG上下文
     */
    private static class RunningDAG {
        final DAGGraph dag;
        final Map<String, Object> context;
        final AtomicBoolean cancelled = new AtomicBoolean(false);

        RunningDAG(DAGGraph dag, Map<String, Object> context) {
            this.dag = dag;
            this.context = context != null ? context : new HashMap<>();
        }
    }

    /**
     * DAG执行结果
     */
    public static class DAGResult {
        public enum ResultStatus {
            SUCCESS,
            PARTIAL_SUCCESS,
            FAILED,
            CANCELLED
        }

        private final String dagId;
        private final ResultStatus status;
        private final Map<String, Object> nodeResults;
        private final Throwable error;
        private final String message;
        private final long timestamp;

        private DAGResult(String dagId, ResultStatus status, Map<String, Object> nodeResults,
                          Throwable error, String message) {
            this.dagId = dagId;
            this.status = status;
            this.nodeResults = nodeResults != null ? nodeResults : new HashMap<>();
            this.error = error;
            this.message = message;
            this.timestamp = System.currentTimeMillis();
        }

        public static DAGResult success(String dagId, Map<String, Object> nodeResults) {
            return new DAGResult(dagId, ResultStatus.SUCCESS, nodeResults, null, "All nodes succeeded");
        }

        public static DAGResult partialSuccess(String dagId, Map<String, Object> nodeResults) {
            return new DAGResult(dagId, ResultStatus.PARTIAL_SUCCESS, nodeResults, null, "Some nodes failed");
        }

        public static DAGResult failed(String dagId, Throwable error) {
            return new DAGResult(dagId, ResultStatus.FAILED, null, error, error != null ? error.getMessage() : "Unknown error");
        }

        public static DAGResult cancelled(String dagId, String reason) {
            return new DAGResult(dagId, ResultStatus.CANCELLED, null, null, reason);
        }

        public String getDagId() { return dagId; }
        public ResultStatus getStatus() { return status; }
        public Map<String, Object> getNodeResults() { return nodeResults; }
        public Throwable getError() { return error; }
        public String getMessage() { return message; }
        public long getTimestamp() { return timestamp; }

        public boolean isSuccess() { return status == ResultStatus.SUCCESS; }
        public boolean isPartialSuccess() { return status == ResultStatus.PARTIAL_SUCCESS; }
        public boolean isFailed() { return status == ResultStatus.FAILED; }
        public boolean isCancelled() { return status == ResultStatus.CANCELLED; }

        @SuppressWarnings("unchecked")
        public <T> T getNodeResult(String nodeId) {
            return (T) nodeResults.get(nodeId);
        }

        @Override
        public String toString() {
            return "DAGResult{" +
                    "dagId='" + dagId + '\'' +
                    ", status=" + status +
                    ", nodeResults=" + nodeResults.size() +
                    ", message='" + message + '\'' +
                    '}';
        }
    }
}
