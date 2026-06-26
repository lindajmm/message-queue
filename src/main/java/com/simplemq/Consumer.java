package com.simplemq;


import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


/**
 * @author: Linda
 * @date: 2026/6/23 16:17
 * @description: 消费者 (Consumer.java)
 * 支持手动提交ACK和幂等性检查。
 */
public class Consumer implements Runnable {
    private final String consumerGroup;
    private final String topic;
    private final int partition;
    private final MessageQueue queue;
    private final OffsetManager offsetManager;
    private final Set<String> processedIds = new HashSet<>();  // 幂等性：已处理消息ID
    private volatile boolean running = true;

    public Consumer(String consumerGroup, String topic, int partition, MessageQueue queue) throws IOException {
        this.consumerGroup = consumerGroup;
        this.topic = topic;
        this.partition = partition;
        this.queue = queue;
        this.offsetManager = new OffsetManager(consumerGroup);
    }

    @Override
    public void run() {
        // 从偏移量管理器恢复消费进度
        long currentOffset = offsetManager.getOffset(topic, partition);
        System.out.println("[Consumer] 启动消费: " + topic + "-" + partition +
                ", 从偏移量 " + currentOffset + " 开始");

        while (running) {
            try {
                Message msg = queue.poll(currentOffset);
                if (msg == null) {
                    Thread.sleep(100);  // 等待新消息
                    continue;
                }

                // 幂等性检查：如果已处理过，直接跳过
                if (processedIds.contains(msg.getId())) {
                    System.out.println("[Consumer] 重复消息已过滤: " + msg.getId());
                    // 仍然要提交偏移量，避免死循环
                    offsetManager.commitOffset(topic, partition, currentOffset);
                    currentOffset++;
                    continue;
                }

                // 业务处理（模拟）
                handleMessage(msg);

                // 处理成功，记录已处理ID（幂等）
                processedIds.add(msg.getId());
                // 手动提交ACK（偏移量）
                offsetManager.commitOffset(topic, partition, currentOffset);
                currentOffset++;

            } catch (Exception e) {
                System.err.println("[Consumer] 消费失败: " + e.getMessage());
                // 生产环境会记录错误并重试，这里简单处理
                try { Thread.sleep(1000); } catch (InterruptedException ie) {}
            }
        }
    }

    /**
     * 模拟业务处理
     */
    private void handleMessage(Message msg) {
        System.out.println("[Consumer] 处理消息: " + msg);
        // 模拟随机处理耗时
        try {
            Thread.sleep((long) (Math.random() * 50));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void stop() {
        this.running = false;
    }
}
