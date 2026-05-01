package com.scheduler.examples;

import com.scheduler.CloudNativeScheduler;
import com.scheduler.audit.AuditLogEntry;
import com.scheduler.audit.AuditLogType;
import com.scheduler.audit.AuditLogLevel;
import com.scheduler.dag.DAGExecutor;
import com.scheduler.dag.DAGGraph;
import com.scheduler.dag.DAGNode;
import com.scheduler.k8s.AutoScaler;
import com.scheduler.k8s.SchedulerCRD;
import com.scheduler.tenant.Tenant;
import com.scheduler.tenant.TenantContext;
import com.scheduler.tenant.TenantManager;
import com.scheduler.tenant.ResourceQuota;
import com.scheduler.tracing.Span;
import com.scheduler.tracing.Tracer;
import com.scheduler.tracing.TraceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.Callable;

/**
 * 云原生调度器演示程序
 * 
 * <p>展示所有云原生功能：</p>
 * <ul>
 *   <li>1. 实时监控指标</li>
 *   <li>2. 链路追踪</li>
 *   <li>3. DAG任务编排</li>
 *   <li>4. 多租户隔离</li>
 *   <li>5. 审计日志</li>
 *   <li>6. K8s Operator和自动伸缩</li>
 * </ul>
 */
public class CloudNativeSchedulerDemo {
    private static final Logger logger = LoggerFactory.getLogger(CloudNativeSchedulerDemo.class);

    public static void main(String[] args) {
        logger.info("=== Cloud Native Scheduler Demo Starting ===");
        logger.info("Today's date: 2026-05-01");

        try {
            // 创建云原生调度器
            CloudNativeScheduler scheduler = CloudNativeScheduler.builder()
                .name("DemoCloudScheduler")
                .concurrency(20)
                .dagConcurrency(10)
                .build();

            // 启动调度器
            scheduler.start();
            logger.info("CloudNativeScheduler started: {}", scheduler.getName());

            // 演示1: 多租户隔离
            demoMultiTenancy(scheduler);

            // 演示2: 链路追踪
            demoTracing(scheduler);

            // 演示3: DAG任务编排
            demoDAGOrchestration(scheduler);

            // 演示4: 任务调度（带追踪和审计）
            demoTaskScheduling(scheduler);

            // 演示5: 实时监控指标
            demoMetrics(scheduler);

            // 演示6: 审计日志
            demoAuditLogging(scheduler);

            // 演示7: K8s Operator和自动伸缩
            demoK8sAutoScaling();

            // 等待任务完成
            Thread.sleep(5000);

            // 打印最终统计
            logger.info("\n=== Final Statistics ===");
            CloudNativeScheduler.SchedulerStats stats = scheduler.getStats();
            logger.info("Scheduler Stats: {}", stats);
            logger.info("Success Rate: {:.2f}%", stats.getSuccessRate());

            // 关闭调度器
            scheduler.shutdown();
            logger.info("=== Cloud Native Scheduler Demo Completed ===");

        } catch (Exception e) {
            logger.error("Demo failed", e);
        }
    }

    // ==================== 演示1: 多租户隔离 ====================

    private static void demoMultiTenancy(CloudNativeScheduler scheduler) throws Exception {
        logger.info("\n=== Demo 1: Multi-Tenancy Isolation ===");

        TenantManager tenantManager = scheduler.getTenantManager();

        // 查看默认租户
        Tenant defaultTenant = tenantManager.getDefaultTenant();
        logger.info("Default Tenant: {}", defaultTenant);
        logger.info("Default Tenant Resource Quota: {}", defaultTenant.getResourceQuota());

        // 创建一个付费租户
        Tenant paidTenant = Tenant.builder("tenant-premium-001")
            .name("Premium Customer Inc.")
            .type(Tenant.TenantType.PAID)
            .resourceQuota(ResourceQuota.paidQuota())
            .build();
        paidTenant.activate();
        tenantManager.registerTenant(paidTenant);

        logger.info("Created Premium Tenant: {}", paidTenant);
        logger.info("Premium Tenant Resource Quota: {}", paidTenant.getResourceQuota());

        // 创建一个试用租户
        Tenant trialTenant = Tenant.builder("tenant-trial-001")
            .name("Trial User")
            .type(Tenant.TenantType.TRIAL)
            .resourceQuota(ResourceQuota.trialQuota())
            .build();
        trialTenant.activate();
        tenantManager.registerTenant(trialTenant);

        logger.info("Created Trial Tenant: {}", trialTenant);

        // 在付费租户上下文中执行任务
        logger.info("\n--- Executing Task in Premium Tenant Context ---");
        scheduler.runWithTenant("tenant-premium-001", () -> {
            logger.info("Current Tenant ID: {}", TenantContext.getCurrentTenantId());
            
            // 这里可以执行租户特定的任务
            Callable<String> task = () -> {
                logger.info("Task executing in tenant: {}", TenantContext.getCurrentTenantId());
                Thread.sleep(100);
                return "Premium Task Result";
            };

            try {
                Future<String> future = scheduler.submit(task, "Premium-Task", "premium-task-001");
                String result = future.get();
                logger.info("Premium Task Result: {}", result);
            } catch (Exception e) {
                logger.error("Task failed", e);
            }
        });

        // 在试用租户上下文中执行任务
        logger.info("\n--- Executing Task in Trial Tenant Context ---");
        scheduler.runWithTenant("tenant-trial-001", () -> {
            logger.info("Current Tenant ID: {}", TenantContext.getCurrentTenantId());

            Callable<String> task = () -> {
                logger.info("Task executing in tenant: {}", TenantContext.getCurrentTenantId());
                Thread.sleep(50);
                return "Trial Task Result";
            };

            try {
                Future<String> future = scheduler.submit(task, "Trial-Task", "trial-task-001");
                String result = future.get();
                logger.info("Trial Task Result: {}", result);
            } catch (Exception e) {
                logger.error("Task failed", e);
            }
        });

        // 查看租户统计
        logger.info("\n--- Tenant Manager Statistics ---");
        TenantManager.ManagerStats tenantStats = tenantManager.getStats();
        logger.info("Tenant Stats: {}", tenantStats);
    }

    // ==================== 演示2: 链路追踪 ====================

    private static void demoTracing(CloudNativeScheduler scheduler) {
        logger.info("\n=== Demo 2: Distributed Tracing ===");

        Tracer tracer = scheduler.getTracer();

        // 开始一个追踪
        logger.info("\n--- Starting Trace: order-processing ---");
        
        // 使用try-with-resources自动管理追踪上下文
        try (TraceContext ctx = tracer.startTrace("order-processing", "user-123")) {
            logger.info("Trace started, traceId: {}", tracer.getCurrentTrace().getTraceId());

            // 创建第一个Span
            try (Span validateSpan = tracer.startSpan("validate-order")) {
                validateSpan.setTaskName("Order Validation");
                validateSpan.setTaskId("order-001");
                validateSpan.setAttribute("orderId", "ORD-2026-0501-001");
                validateSpan.setAttribute("amount", 999.99);

                // 模拟验证
                Thread.sleep(100);
                logger.info("Order validated: {}", validateSpan.getTaskName());

                // 创建子Span（嵌套）
                try (Span checkStockSpan = tracer.startSpan("check-stock", validateSpan)) {
                    checkStockSpan.setTaskName("Stock Check");
                    checkStockSpan.setAttribute("productId", "PROD-001");
                    checkStockSpan.setAttribute("quantity", 5);

                    Thread.sleep(50);
                    logger.info("Stock checked: 5 units available");
                    checkStockSpan.setStatusOk();
                }

                validateSpan.setStatusOk();
            }

            // 创建另一个Span
            try (Span processSpan = tracer.startSpan("process-payment")) {
                processSpan.setTaskName("Payment Processing");
                processSpan.setAttribute("paymentMethod", "CREDIT_CARD");
                processSpan.setAttribute("amount", 999.99);

                // 模拟支付处理
                Thread.sleep(150);
                logger.info("Payment processed successfully");
                processSpan.setStatusOk();
            }

            // 创建一个失败的Span（演示错误处理）
            try (Span notifySpan = tracer.startSpan("send-notification")) {
                notifySpan.setTaskName("Send Notification");
                
                // 模拟失败
                throw new RuntimeException("Email service unavailable");
                
            } catch (Exception e) {
                // 错误会被Span的try-with-resources自动记录
                logger.info("Notification failed (expected), error recorded in span");
            }

            // 结束追踪
            tracer.endTrace();
            logger.info("Trace completed");

        } catch (Exception e) {
            logger.error("Trace error", e);
        }

        // 演示追踪上下文传递
        logger.info("\n--- Trace Context Passing ---");
        // 在实际场景中，Trace ID可以通过消息队列、HTTP头等方式传递
        // 这里展示如何在不同的执行点恢复追踪
    }

    // ==================== 演示3: DAG任务编排 ====================

    private static void demoDAGOrchestration(CloudNativeScheduler scheduler) throws Exception {
        logger.info("\n=== Demo 3: DAG Task Orchestration ===");

        // 创建一个DAG：数据处理流水线
        // extract -> transform -> load
        // extract -> validate -> load
        logger.info("\n--- Creating Data Pipeline DAG ---");
        
        DAGGraph dag = new DAGGraph("data-pipeline-001", "Daily Data Processing Pipeline", "ETL pipeline for daily data processing");

        // 创建节点
        DAGNode extractNode = DAGNode.builder("extract")
            .name("Data Extraction")
            .description("Extract data from source databases")
            .build();

        DAGNode transformNode = DAGNode.builder("transform")
            .name("Data Transformation")
            .description("Transform and clean data")
            .dependsOn("extract")
            .build();

        DAGNode validateNode = DAGNode.builder("validate")
            .name("Data Validation")
            .description("Validate data integrity")
            .dependsOn("extract")
            .build();

        DAGNode loadNode = DAGNode.builder("load")
            .name("Data Loading")
            .description("Load data to target")
            .dependsOn("transform", "validate")  // 依赖两个节点
            .build();

        // 添加节点到DAG
        dag.addNode(extractNode);
        dag.addNode(transformNode);
        dag.addNode(validateNode);
        dag.addNode(loadNode);

        // 建立依赖关系
        dag.addDependency("extract", "transform");
        dag.addDependency("extract", "validate");
        dag.addDependency("transform", "load");
        dag.addDependency("validate", "load");

        // 验证DAG（检查环）
        boolean valid = dag.validate();
        logger.info("DAG Validation: {}", valid ? "PASSED" : "FAILED");

        // 执行拓扑排序
        List<String> order = dag.topologicalSort();
        logger.info("Topological Order: {}", order);

        // 获取起始节点和结束节点
        logger.info("Start Nodes: {}", dag.getStartNodes());
        logger.info("End Nodes: {}", dag.getEndNodes());

        // 执行DAG
        logger.info("\n--- Executing DAG ---");
        DAGExecutor.DAGResult result = scheduler.executeDAG(dag).get();

        logger.info("DAG Execution Result:");
        logger.info("  Status: {}", result.getStatus());
        logger.info("  Message: {}", result.getMessage());
        if (result.isSuccess()) {
            logger.info("  Node Results: {}", result.getNodeResults());
        }

        // 演示一个有环的DAG（应该检测失败）
        logger.info("\n--- Testing Cycle Detection ---");
        try {
            DAGGraph cyclicDAG = new DAGGraph("cyclic-dag", "Cyclic DAG", "DAG with cycle");
            
            DAGNode a = DAGNode.builder("A").name("Node A").build();
            DAGNode b = DAGNode.builder("B").name("Node B").dependsOn("A").build();
            DAGNode c = DAGNode.builder("C").name("Node C").dependsOn("B").build();
            
            cyclicDAG.addNode(a);
            cyclicDAG.addNode(b);
            cyclicDAG.addNode(c);
            
            // 创建环：C -> A
            cyclicDAG.addDependency("C", "A");  // 这会创建一个环

            boolean cyclicValid = cyclicDAG.validate();
            logger.info("Cyclic DAG Validation: {}", cyclicValid ? "PASSED (BUG!)" : "FAILED (CORRECT!)");

        } catch (DAGGraph.CycleDetectedException e) {
            logger.info("Cycle Detected (CORRECT!): {}", e.getMessage());
        }
    }

    // ==================== 演示4: 任务调度（带追踪和审计） ====================

    private static void demoTaskScheduling(CloudNativeScheduler scheduler) throws Exception {
        logger.info("\n=== Demo 4: Task Scheduling with Tracing & Auditing ===");

        // 创建一个简单任务
        Callable<String> simpleTask = () -> {
            logger.info("Executing simple task...");
            Thread.sleep(100);
            return "Simple Task Result: SUCCESS";
        };

        // 提交任务（自动开始追踪和记录审计）
        logger.info("\n--- Submitting Simple Task ---");
        Future<String> future = scheduler.submit(simpleTask, "Simple-Task", "task-001");
        String result = future.get();
        logger.info("Task Result: {}", result);

        // 创建一个会失败的任务
        Callable<String> failingTask = () -> {
            logger.info("Executing failing task...");
            Thread.sleep(50);
            throw new RuntimeException("Something went wrong!");
        };

        // 提交失败任务
        logger.info("\n--- Submitting Failing Task ---");
        try {
            Future<String> failFuture = scheduler.submit(failingTask, "Failing-Task", "task-002");
            String failResult = failFuture.get();
            logger.info("Task Result (should not reach): {}", failResult);
        } catch (Exception e) {
            logger.info("Task failed as expected: {}", e.getMessage());
        }

        // 查看统计
        logger.info("\n--- Task Statistics ---");
        logger.info("Submitted: {}", scheduler.getSubmittedCount());
        logger.info("Completed: {}", scheduler.getCompletedCount());
        logger.info("Failed: {}", scheduler.getFailedCount());
    }

    // ==================== 演示5: 实时监控指标 ====================

    private static void demoMetrics(CloudNativeScheduler scheduler) {
        logger.info("\n=== Demo 5: Real-time Metrics Monitoring ===");

        // 获取指标
        com.scheduler.metrics.SchedulerMetrics.QuickStats quickStats = scheduler.getQuickStats();
        logger.info("Quick Stats: {}", quickStats);

        // 导出Prometheus格式
        logger.info("\n--- Prometheus Format Metrics ---");
        String prometheusMetrics = scheduler.exportMetrics();
        logger.info("Metrics count: {}", prometheusMetrics.split("\n").length);
        // 打印前几行
        String[] lines = prometheusMetrics.split("\n");
        for (int i = 0; i < Math.min(10, lines.length); i++) {
            logger.info("  {}", lines[i]);
        }
    }

    // ==================== 演示6: 审计日志 ====================

    private static void demoAuditLogging(CloudNativeScheduler scheduler) {
        logger.info("\n=== Demo 6: Audit Logging ===");

        com.scheduler.audit.AuditLogger auditLogger = scheduler.getAuditLogger();

        // 记录各种审计事件
        logger.info("\n--- Logging Audit Events ---");

        // 任务相关
        auditLogger.logTaskSubmit("job-001", "Daily Report Generation");
        auditLogger.logTaskStart("job-001", "Daily Report Generation");
        auditLogger.logTaskSuccess("job-001", "Daily Report Generation", 2500);

        // 用户相关
        auditLogger.logUserLogin("user-001", true, "192.168.1.100");
        auditLogger.logUserLogin("user-002", false, "192.168.1.200");  // 失败登录

        // 权限相关
        auditLogger.logPermissionDenied("user-003", "delete_job", "job-001");

        // 租户相关
        auditLogger.logTenantCreate("tenant-new-001", "New Customer LLC");

        // 安全事件
        auditLogger.log(
            AuditLogType.ANOMALY_ACCESS,
            AuditLogLevel.CRITICAL,
            "Suspicious access attempt from unknown IP: 10.0.0.1",
            false,
            "IP not in whitelist",
            java.util.Map.of("sourceIp", "10.0.0.1", "attemptCount", 5)
        );

        // 查询审计日志
        logger.info("\n--- Querying Audit Logs ---");

        // 按类型查询
        List<AuditLogEntry> taskLogs = auditLogger.getByType(AuditLogType.TASK_SUBMIT, 10);
        logger.info("Task Submit Logs: {} entries", taskLogs.size());

        // 按级别查询（WARN及以上）
        List<AuditLogEntry> warnLogs = auditLogger.getByLevel(AuditLogLevel.WARN, 10);
        logger.info("WARN+ Logs: {} entries", warnLogs.size());

        // 打印一些日志
        logger.info("\n--- Sample Audit Logs ---");
        for (AuditLogEntry entry : taskLogs) {
            logger.info("  [{}] {} - {} (success: {})",
                entry.getLevel(),
                entry.getType(),
                entry.getDescription(),
                entry.isSuccess()
            );
        }
    }

    // ==================== 演示7: K8s Operator和自动伸缩 ====================

    private static void demoK8sAutoScaling() {
        logger.info("\n=== Demo 7: K8s Operator & Auto Scaling ===");

        // 创建调度器CRD
        logger.info("\n--- Creating Scheduler CRD ---");
        SchedulerCRD crd = new SchedulerCRD();
        crd.setName("production-scheduler");
        crd.setNamespace("scheduler-system");

        // 设置规格
        SchedulerCRD.Spec spec = crd.getSpec();
        spec.setReplicas(3);
        spec.setImage("scheduler:v1.0.0");

        // 设置资源
        SchedulerCRD.Resources resources = spec.getResources();
        resources.setCpuLimit("2");
        resources.setMemoryLimit("4Gi");
        resources.setCpuRequest("1");
        resources.setMemoryRequest("2Gi");

        // 设置自动伸缩
        SchedulerCRD.AutoScaling autoScaling = spec.getAutoScaling();
        autoScaling.setEnabled(true);
        autoScaling.setMinReplicas(2);
        autoScaling.setMaxReplicas(10);
        autoScaling.setTargetCPUUtilization(70);
        autoScaling.setTargetMemoryUtilization(80);
        autoScaling.setTargetQueueUtilization(80);

        // 设置调度器配置
        SchedulerCRD.SchedulerConfig config = spec.getConfig();
        config.setMaxConcurrency(100);
        config.setRateLimit(1000.0);
        config.setMaxQueueSize(10000);

        // 设置状态（模拟K8s中的实际状态）
        SchedulerCRD.Status status = crd.getStatus();
        status.setCurrentReplicas(3);
        status.setReadyReplicas(3);
        status.setCpuUtilizationPercent(75);
        status.setMemoryUtilizationPercent(60);
        status.setQueueLength(1500);
        status.setQueueUtilizationPercent(75);
        status.setRunningTasks(45);

        logger.info("CRD Spec:");
        logger.info("  Replicas: {}", spec.getReplicas());
        logger.info("  Image: {}", spec.getImage());
        logger.info("  CPU Limit: {}", resources.getCpuLimit());
        logger.info("  Memory Limit: {}", resources.getMemoryLimit());
        logger.info("  AutoScaling Enabled: {}", autoScaling.isEnabled());
        logger.info("  Min Replicas: {}, Max Replicas: {}", autoScaling.getMinReplicas(), autoScaling.getMaxReplicas());
        logger.info("  Target CPU: {}%, Target Queue: {}%", autoScaling.getTargetCPUUtilization(), autoScaling.getTargetQueueUtilization());

        logger.info("\nCRD Status (current):");
        logger.info("  Ready Replicas: {}/{}", status.getReadyReplicas(), status.getCurrentReplicas());
        logger.info("  CPU: {}%, Memory: {}%", status.getCpuUtilizationPercent(), status.getMemoryUtilizationPercent());
        logger.info("  Queue: {} ({}%)", status.getQueueLength(), status.getQueueUtilizationPercent());
        logger.info("  Running Tasks: {}", status.getRunningTasks());

        // 创建自动伸缩器
        logger.info("\n--- Creating AutoScaler ---");
        AutoScaler autoScaler = new AutoScaler("demo-scaler", crd, 5);  // 5秒检查间隔

        // 设置伸缩监听器
        autoScaler.setScaleListener(event -> {
            logger.info("Scale Event Detected:");
            logger.info("  Type: {}", event.getType());
            logger.info("  Current: {} -> Desired: {}", event.getCurrentReplicas(), event.getDesiredReplicas());
            logger.info("  Reason: {}", event.getReason());
            logger.info("  Metrics: {}", event.getMetrics());
        });

        // 检查是否需要伸缩
        logger.info("\n--- Checking Scaling Needs ---");
        logger.info("CPU Target: {}%, Current: {}%", autoScaling.getTargetCPUUtilization(), status.getCpuUtilizationPercent());
        logger.info("Queue Target: {}%, Current: {}%", autoScaling.getTargetQueueUtilization(), status.getQueueUtilizationPercent());

        // 手动触发检查
        autoScaler.triggerCheck();

        // 演示不同指标下的缩容/扩容决策
        logger.info("\n--- Simulating Different Scenarios ---");

        // 场景1: 低负载（应该缩容）
        status.setCpuUtilizationPercent(20);
        status.setMemoryUtilizationPercent(25);
        status.setQueueUtilizationPercent(15);
        status.setRunningTasks(5);

        // 计算期望副本数
        int desired = crd.calculateDesiredReplicas();
        logger.info("\nScenario 1 - Low Load:");
        logger.info("  CPU: {}%, Queue: {}%", status.getCpuUtilizationPercent(), status.getQueueUtilizationPercent());
        logger.info("  Needs Scale Up: {}", crd.needsScaleUp());
        logger.info("  Needs Scale Down: {}", crd.needsScaleDown());
        logger.info("  Desired Replicas: {}", desired);

        // 场景2: 高负载（应该扩容）
        status.setCpuUtilizationPercent(85);
        status.setMemoryUtilizationPercent(75);
        status.setQueueUtilizationPercent(90);
        status.setRunningTasks(120);

        desired = crd.calculateDesiredReplicas();
        logger.info("\nScenario 2 - High Load:");
        logger.info("  CPU: {}%, Queue: {}%", status.getCpuUtilizationPercent(), status.getQueueUtilizationPercent());
        logger.info("  Needs Scale Up: {}", crd.needsScaleUp());
        logger.info("  Needs Scale Down: {}", crd.needsScaleDown());
        logger.info("  Desired Replicas: {}", desired);
    }
}
