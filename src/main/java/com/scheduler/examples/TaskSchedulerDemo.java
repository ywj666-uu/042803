package com.scheduler.examples;

import com.scheduler.TaskSchedulerClient;
import com.scheduler.core.*;
import com.scheduler.monitor.TaskMonitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * 任务调度器演示程序
 * 展示任务调度系统的各种功能
 */
public class TaskSchedulerDemo {
    private static final Logger logger = LoggerFactory.getLogger(TaskSchedulerDemo.class);

    public static void main(String[] args) {
        logger.info("=== Task Scheduler Demo Starting ===");

        // 创建任务调度器客户端
        TaskSchedulerClient scheduler = new TaskSchedulerClient("DemoScheduler", 5, 10);

        try {
            // 启动调度器
            scheduler.start();
            logger.info("Scheduler started successfully");

            // 添加告警处理器
            scheduler.addAlertHandler(new CustomAlertHandler());

            // 演示1: 立即执行任务
            demoImmediateExecution(scheduler);

            // 演示2: 延迟执行任务
            demoDelayedExecution(scheduler);

            // 演示3: 固定延迟任务
            demoFixedDelayTask(scheduler);

            // 演示4: 固定频率任务
            demoFixedRateTask(scheduler);

            // 演示5: Cron表达式任务
            demoCronTask(scheduler);

            // 演示6: 任务重试机制
            demoRetryMechanism(scheduler);

            // 演示7: 任务超时机制
            demoTimeoutMechanism(scheduler);

            // 演示8: 任务暂停/恢复
            demoPauseResume(scheduler);

            // 等待一段时间让任务执行
            logger.info("=== Waiting for tasks to execute (15 seconds) ===");
            Thread.sleep(15000);

            // 打印统计信息
            logger.info("=== Statistics ===");
            scheduler.printStatistics();

            // 获取特定任务的统计信息
            TaskSchedulerClient.TaskStatistics stats = scheduler.getTaskStatistics("simple-task-1");
            logger.info("Simple Task Statistics: {}", stats);

        } catch (Exception e) {
            logger.error("Demo failed", e);
        } finally {
            // 关闭调度器
            logger.info("=== Shutting down scheduler ===");
            scheduler.shutdown();
            logger.info("=== Task Scheduler Demo Completed ===");
        }
    }

    /**
     * 演示1: 立即执行任务
     */
    private static void demoImmediateExecution(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 1: Immediate Execution ===");
        
        // 创建简单任务
        SimpleTask task = new SimpleTask(
                "simple-task-1",
                "Simple Task 1",
                "Hello, Task Scheduler!"
        );
        
        // 提交任务立即执行
        scheduler.submit(task);
        logger.info("Submitted immediate task: {}", task.getTaskId());
    }

    /**
     * 演示2: 延迟执行任务
     */
    private static void demoDelayedExecution(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 2: Delayed Execution ===");
        
        SimpleTask task = new SimpleTask(
                "delayed-task-1",
                "Delayed Task 1",
                "I was delayed by 3 seconds!"
        );
        
        // 延迟3秒执行
        scheduler.schedule(task, 3, TimeUnit.SECONDS);
        logger.info("Submitted delayed task (3 seconds): {}", task.getTaskId());
    }

    /**
     * 演示3: 固定延迟任务
     */
    private static void demoFixedDelayTask(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 3: Fixed Delay Task ===");
        
        SimpleTask task = new SimpleTask(
                "fixed-delay-task-1",
                "Fixed Delay Task",
                "Fixed delay execution"
        );
        
        // 初始延迟1秒，之后每次执行完成后延迟2秒再执行
        scheduler.scheduleWithFixedDelay(task, 1, 2, TimeUnit.SECONDS);
        logger.info("Submitted fixed delay task (initial delay: 1s, delay: 2s): {}", 
                task.getTaskId());
    }

    /**
     * 演示4: 固定频率任务
     */
    private static void demoFixedRateTask(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 4: Fixed Rate Task ===");
        
        SimpleTask task = new SimpleTask(
                "fixed-rate-task-1",
                "Fixed Rate Task",
                "Fixed rate execution"
        );
        
        // 初始延迟2秒，之后每3秒执行一次
        scheduler.scheduleAtFixedRate(task, 2, 3, TimeUnit.SECONDS);
        logger.info("Submitted fixed rate task (initial delay: 2s, period: 3s): {}", 
                task.getTaskId());
    }

    /**
     * 演示5: Cron表达式任务
     */
    private static void demoCronTask(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 5: Cron Expression Task ===");
        
        SimpleTask task = new SimpleTask(
                "cron-task-1",
                "Cron Task",
                "Cron scheduled execution"
        );
        
        // 每5秒执行一次（秒 分 时 日 月 周）
        String cronExpression = "*/5 * * * * ?";
        
        try {
            scheduler.scheduleWithCron(task, cronExpression);
            logger.info("Submitted cron task (cron: {}): {}", cronExpression, task.getTaskId());
        } catch (Exception e) {
            logger.error("Failed to schedule cron task", e);
        }
    }

    /**
     * 演示6: 任务重试机制
     */
    private static void demoRetryMechanism(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 6: Retry Mechanism ===");
        
        // 创建一个会失败2次后才成功的任务
        RetryableTask task = new RetryableTask(
                "retry-task-1",
                "Retry Task",
                2  // 失败2次后成功
        );
        
        // 配置任务：最多重试3次，重试间隔1秒
        TaskConfig config = new TaskConfig();
        config.setMaxRetryCount(3)
              .setRetryInterval(1, TimeUnit.SECONDS)
              .setAlertOnFailure(true);
        
        task.setTaskConfig(config);
        
        // 提交任务
        scheduler.submit(task);
        logger.info("Submitted retry task (max retries: 3, fail before success: 2): {}", 
                task.getTaskId());
    }

    /**
     * 演示7: 任务超时机制
     */
    private static void demoTimeoutMechanism(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 7: Timeout Mechanism ===");
        
        // 创建一个需要5秒才能完成的任务
        LongRunningTask task = new LongRunningTask(
                "timeout-task-1",
                "Timeout Task",
                5000  // 执行时间5秒
        );
        
        // 配置任务：超时时间2秒
        TaskConfig config = new TaskConfig();
        config.setTimeout(2, TimeUnit.SECONDS)
              .setAlertOnFailure(true);
        
        task.setTaskConfig(config);
        
        // 提交任务
        scheduler.submit(task);
        logger.info("Submitted timeout task (execution time: 5s, timeout: 2s): {}", 
                task.getTaskId());
    }

    /**
     * 演示8: 任务暂停/恢复
     */
    private static void demoPauseResume(TaskSchedulerClient scheduler) {
        logger.info("\n=== Demo 8: Pause/Resume ===");
        
        // 创建固定频率任务
        SimpleTask task = new SimpleTask(
                "pause-resume-task-1",
                "Pause/Resume Task",
                "Pause and resume demo"
        );
        
        // 每2秒执行一次
        scheduler.scheduleAtFixedRate(task, 1, 2, TimeUnit.SECONDS);
        logger.info("Submitted pause/resume task: {}", task.getTaskId());
        
        // 启动一个线程来演示暂停和恢复
        new Thread(() -> {
            try {
                // 等待3秒
                Thread.sleep(3000);
                
                // 暂停任务
                logger.info("Pausing task: {}", task.getTaskId());
                scheduler.pause(task.getTaskId());
                
                // 暂停3秒
                Thread.sleep(3000);
                
                // 恢复任务
                logger.info("Resuming task: {}", task.getTaskId());
                scheduler.resume(task.getTaskId());
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }

    /**
     * 自定义告警处理器
     */
    private static class CustomAlertHandler implements TaskMonitor.AlertHandler {
        @Override
        public void handle(TaskMonitor.AlertInfo alertInfo) {
            logger.error("=== ALERT RECEIVED ===");
            logger.error("Task ID: {}", alertInfo.getTaskId());
            logger.error("Task Name: {}", alertInfo.getTaskName());
            logger.error("Status: {}", alertInfo.getStatus());
            logger.error("Execution Time: {}ms", alertInfo.getExecutionTime());
            logger.error("Retry Count: {}", alertInfo.getRetryCount());
            logger.error("Timestamp: {}", alertInfo.getTimestamp());
            if (alertInfo.getException() != null) {
                logger.error("Exception: {}", alertInfo.getException().getMessage());
            }
            logger.error("======================");
        }
    }
}
