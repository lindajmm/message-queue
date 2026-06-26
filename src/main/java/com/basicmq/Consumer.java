package com.basicmq;


/**
 * @author: Linda
 * @date: 2026/6/23 16:47
 * @description:
 */

public class Consumer {
    public static void main(String[] args) {
        System.out.println("=== 消费者启动，等待消息 ===");
        System.out.println("分区列表: " + SimpleMQ.getPartitions());
        // 每个分区启动一个消费者线程（保证顺序）
        for (int partition : SimpleMQ.getPartitions()) {
            final int p = partition;


            new Thread(() -> {
                System.out.println("[线程] 开始监听分区" + p);
                while (true) {
//                    Message msg = SimpleMQ.poll(partition);
                    Message msg = SimpleMQ.poll(p);
                    if (msg == null) {
                        try { Thread.sleep(10); } catch (Exception e) {}
                        continue;
                    }
                    // 处理消息（模拟业务）
//                    System.out.println("[消费] 分区" + partition + " → " + msg.body);
                    System.out.println("[消费] 分区" + p + " → " + msg.body);
                }
            }).start();
        }

        // ⚠️ 关键：让主线程一直等待，否则JVM会立即退出
        try {
            Thread.sleep(Long.MAX_VALUE);  // 或者使用 CountDownLatch
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
