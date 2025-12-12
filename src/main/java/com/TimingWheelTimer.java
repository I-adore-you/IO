package com;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 时间轮定时器实现
 *
 * 功能：
 * 1. 支持添加延迟任务（Runnable）
 * 2. 支持取消任务
 * 3. 自动推进时间轮
 * 4. 处理到期任务
 */
public class TimingWheelTimer {

    // 时间轮的基本配置
    private final long tickMs;          // 一个tick的时间（毫秒）
    private final int wheelSize;        // 时间轮槽位数
    private final long interval;        // 时间轮总跨度（tickMs * wheelSize）
    private final AtomicLong currentTime; // 当前时间（毫秒时间戳）

    // 时间轮数据结构
    private final List<Set<TimerTaskEntry>> buckets;
    private volatile int currentIndex;  // 当前指针位置

    // 任务管理
    private final Map<String, TimerTaskEntry> taskRegistry = new ConcurrentHashMap<>();
    private final Executor taskExecutor;

    // 时间推进线程
    private final Thread tickerThread;
    private volatile boolean running = true;

    /**
     * 定时任务条目
     */
    private static class TimerTaskEntry {
        final String taskId;
        final Runnable task;
        final long expirationMs; // 绝对到期时间戳
        int rounds;              // 剩余圈数
        int bucketIndex;         // 所在桶索引

        TimerTaskEntry(String taskId, Runnable task, long expirationMs) {
            this.taskId = taskId;
            this.task = task;
            this.expirationMs = expirationMs;
        }
    }

    /**
     * 构造时间轮
     *
     * @param tickMs 时间轮精度（毫秒）
     * @param wheelSize 时间轮槽位数
     * @param taskExecutor 任务执行线程池
     */
    public TimingWheelTimer(long tickMs, int wheelSize, Executor taskExecutor) {
        this.tickMs = tickMs;
        this.wheelSize = wheelSize;
        this.interval = tickMs * wheelSize;
        this.currentTime = new AtomicLong(System.currentTimeMillis());
        this.taskExecutor = taskExecutor;

        // 初始化时间轮桶
        this.buckets = new ArrayList<>(wheelSize);
        for (int i = 0; i < wheelSize; i++) {
            buckets.add(Collections.synchronizedSet(new HashSet<>()));
        }

        // 启动时间推进线程
        this.tickerThread = new Thread(this::advanceClock);
        this.tickerThread.setName("TimingWheel-Ticker");
        this.tickerThread.setDaemon(true);
        this.tickerThread.start();
    }

    /**
     * 添加延迟任务
     *
     * @param taskId 任务ID（用于取消）
     * @param task 任务逻辑
     * @param delayMs 延迟时间（毫秒）
     */
    public void addTask(String taskId, Runnable task, long delayMs) {
        long now = System.currentTimeMillis();
        long expirationMs = now + delayMs;

        // 如果任务已经到期，立即执行
        if (expirationMs <= now) {
            taskExecutor.execute(task);
            return;
        }

        TimerTaskEntry entry = new TimerTaskEntry(taskId, task, expirationMs);

        // 计算任务在时间轮中的位置
        synchronized (this) {
            long relativeTime = expirationMs - currentTime.get();

            // 计算圈数：任务需要经过的完整轮数
            entry.rounds = (int) (relativeTime / interval);

            // 计算桶索引：在当前轮中的位置
            long ticks = relativeTime / tickMs;
            int bucketIndex = (int) ((currentIndex + ticks) % wheelSize);
            entry.bucketIndex = bucketIndex;

            // 注册任务
            taskRegistry.put(taskId, entry);
            buckets.get(bucketIndex).add(entry);
        }
    }

    /**
     * 取消任务
     *
     * @param taskId 任务ID
     * @return 是否取消成功
     */
    public boolean cancelTask(String taskId) {
        TimerTaskEntry entry = taskRegistry.remove(taskId);
        if (entry != null) {
            synchronized (this) {
                return buckets.get(entry.bucketIndex).remove(entry);
            }
        }
        return false;
    }

    /**
     * 时间推进逻辑（由Ticker线程执行）
     */
    private void advanceClock() {
        try {
            while (running) {
                // 等待下一个tick
                Thread.sleep(tickMs);

                // 更新时间戳
                long newTime = System.currentTimeMillis();
                long oldTime = currentTime.getAndSet(newTime);

                // 计算需要推进的槽位数（处理时间跳跃）
                long elapsed = newTime - oldTime;
                int steps = (int) (elapsed / tickMs);

                // 逐步推进时间轮
                for (int i = 0; i < steps && running; i++) {
                    moveToNextBucket();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 移动到下一个桶
     */
    private void moveToNextBucket() {
        synchronized (this) {
            // 移动到下一个槽位
            currentIndex = (currentIndex + 1) % wheelSize;

            // 处理当前槽位中的所有任务
            Set<TimerTaskEntry> bucket = buckets.get(currentIndex);
            Iterator<TimerTaskEntry> iterator = bucket.iterator();

            while (iterator.hasNext()) {
                TimerTaskEntry entry = iterator.next();

                // 减少圈数
                if (entry.rounds > 0) {
                    entry.rounds--;
                    continue;
                }

                // 检查是否到期
                if (System.currentTimeMillis() >= entry.expirationMs) {
                    // 执行任务
                    taskExecutor.execute(() -> {
                        try {
                            entry.task.run();
                        } finally {
                            // 清理任务
                            taskRegistry.remove(entry.taskId);
                        }
                    });

                    // 从桶中移除
                    iterator.remove();
                }
            }
        }
    }

    /**
     * 停止时间轮
     */
    public void shutdown() {
        running = false;
        tickerThread.interrupt();
    }

    /**
     * 获取时间轮状态
     */
    public String getStatus() {
        return String.format("TimingWheel[tickMs=%d, size=%d, currentIndex=%d, tasks=%d]",
                tickMs, wheelSize, currentIndex, taskRegistry.size());
    }

    // 测试用例
    public static void main(String[] args) throws InterruptedException {
        // 创建线程池
        ExecutorService executor = Executors.newFixedThreadPool(4);

        // 创建时间轮：精度100ms，60个槽（总跨度6秒）
        TimingWheelTimer timer = new TimingWheelTimer(100, 60, executor);

        System.out.println("Starting timing wheel: " + timer.getStatus());

        // 添加不同延迟的任务
        timer.addTask("task1", () -> System.out.println("Task1 executed at " + System.currentTimeMillis()), 500);
        timer.addTask("task2", () -> System.out.println("Task2 executed at " + System.currentTimeMillis()), 1500);
        timer.addTask("task3", () -> System.out.println("Task3 executed at " + System.currentTimeMillis()), 3000);

        // 添加一个需要多圈的任务（7秒 > 6秒总跨度）
        timer.addTask("long-task", () -> System.out.println("Long task executed at " + System.currentTimeMillis()), 7000);

        // 添加一个会取消的任务
        String cancelTaskId = "cancel-me";
        timer.addTask(cancelTaskId, () -> System.out.println("This should not be printed"), 2000);

        // 等待一段时间后取消任务
        new Thread(() -> {
            try {
                Thread.sleep(1000);
                if (timer.cancelTask(cancelTaskId)) {
                    System.out.println("Task canceled successfully");
                }
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }).start();

        // 运行一段时间后关闭
        Thread.sleep(10000);
        timer.shutdown();
        executor.shutdown();
        System.out.println("Timing wheel stopped");
    }
}