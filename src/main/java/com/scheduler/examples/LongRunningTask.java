package com.scheduler.examples;

import com.scheduler.core.AbstractTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 长时间运行任务示例
 * 演示任务超时机制
 */
public class LongRunningTask extends AbstractTask<String> {
    private static final Logger logger = LoggerFactory.getLogger(LongRunningTask.class);

    private final long executionTimeMs;
    private volatile boolean interrupted = false;

    /**
     * 构造函数
     *
     * @param taskId          任务ID
     * @param taskName        任务名称
     * @param executionTimeMs 执行时间（毫秒）
     */
    public LongRunningTask(String taskId, String taskName, long executionTimeMs) {
        super(taskId, taskName);
        this.executionTimeMs = executionTimeMs;
        this.setDescription("A long running task that takes " + executionTimeMs + "ms to execute");
    }

    @Override
    protected String execute() throws Exception {
        logger.info("Starting long running task: {}, expected execution time: {}ms", 
                getTaskName(), executionTimeMs);

        long startTime = System.currentTimeMillis();
        long remainingTime = executionTimeMs;

        // 分段睡眠，以便能够响应中断
        while (remainingTime > 0 && !interrupted) {
            long sleepTime = Math.min(remainingTime, 100); // 每次睡眠100ms
            
            try {
                Thread.sleep(sleepTime);
            } catch (InterruptedException e) {
                logger.warn("Task {} was interrupted during execution", getTaskName());
                interrupted = true;
                Thread.currentThread().interrupt();
                throw e;
            }
            
            remainingTime -= sleepTime;
        }

        if (interrupted) {
            logger.warn("Task {} was interrupted", getTaskName());
            throw new InterruptedException("Task was interrupted");
        }

        long actualTime = System.currentTimeMillis() - startTime;
        String result = "Long running task " + getTaskName() + " completed in " + actualTime + "ms";
        logger.info("Task {} completed successfully", getTaskName());
        
        return result;
    }

    /**
     * 中断任务
     */
    public void interrupt() {
        this.interrupted = true;
    }
}
