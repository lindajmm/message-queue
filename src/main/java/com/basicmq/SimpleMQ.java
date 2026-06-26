package com.basicmq;



import java.util.*;
import java.util.concurrent.*;


/**
 * @author: Linda
 * @date: 2026/6/23 16:46
 * @description: 核心引擎 — SimpleMQ.java
 * 这是最核心的部分，一个类同时实现了：存储队列 + 分区路由 + 顺序保证。
 * 看明白了吗？核心就是4件事：
 * 1. 一个 Map<Integer, BlockingQueue> 存储所有消息
 * 2. send() 方法根据 key.hashCode() 取模决定去哪个分区
 * 3. 同一个分区内的 BlockingQueue 天然保证 先进先出
 * 4. 消费者从指定分区 poll()，就能按顺序拿到消息
 */
public class SimpleMQ {
    // 核心数据结构：Map<分区号, 阻塞队列>
    // 每个分区是一个独立的队列，保证先进先出
    private static final Map<Integer, BlockingQueue<Message>> QUEUES = new ConcurrentHashMap<>();
    private static final int PARTITION_COUNT = 3;  // 固定3个分区

    static {
        System.out.println("=== SimpleMQ 类被加载，初始化队列 ===");
        for (int i = 0; i < PARTITION_COUNT; i++) {
            QUEUES.put(i, new LinkedBlockingQueue<>());
        }
    }

    /**
     * 发送消息：根据key取模路由到指定分区
     */
    public static void send(String key, String body) {
        // 1. 计算分区号（同一个key永远进同一个分区）
        int partition = Math.abs(key.hashCode()) % PARTITION_COUNT;

        // 2. 创建消息
        Message msg = new Message(key, body);
        msg.partition = partition;

        // 3. 放入对应的队列
        QUEUES.get(partition).offer(msg);
        String name = Thread.currentThread().getName();

        System.out.println("Thread name - "+name +", [发送] key=" + key + ", body=" + body + " → 分区" + partition);
    }

    /**
     * 消费消息：从指定分区取消息（保证分区内顺序）
     */
    public static Message poll(int partition) {

        return QUEUES.get(partition).poll();
    }

    /**
     * 获取所有分区号
     */
    public static List<Integer> getPartitions() {
        return new ArrayList<>(QUEUES.keySet());
    }
}
