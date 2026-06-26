package com.socketmqwithstoreindex;



import java.util.*;
import java.util.concurrent.ConcurrentHashMap;



/**
 * @author: Linda
 * @date: 2026/6/23 18:07
 * @description: 消费者启动类 ConsumerMain.java
 */
public class ConsumerMain {
    private static final String CONSUMER_ID = "consumer-group-1";
    // 幂等集合：记录已处理的消息ID（实际生产会用Redis或数据库）
    private static final Set<String> PROCESSED_IDS = ConcurrentHashMap.newKeySet();

    public static void main(String[] args) throws Exception {
        System.out.println("=== 消费者启动 (ID: " + CONSUMER_ID + ") ===");

        List<Integer> partitions;
        try (MQClient client = new MQClient("localhost", 8888)) {
            partitions = client.getPartitions();
            System.out.println("分区列表: " + partitions);
        }

        for (int partition : partitions) {
            new Thread(() -> {
                try (MQClient c = new MQClient("localhost", 8888)) {
                    // 从Broker恢复消费进度
                    long currentOffset = c.getOffset(partition, CONSUMER_ID);
                    System.out.println("[线程] 分区" + partition + " 从 offset=" + currentOffset + " 开始");

                    while (true) {
                        Message msg = c.consume(partition, CONSUMER_ID);
                        if (msg == null) {
                            Thread.sleep(200);
                            continue;
                        }
                        // ✅ msg.offset 现在应该正确了
                        System.out.println("[消费] 分区" + partition + " → " + msg.getBody() + ", offset=" + msg.getOffset());

                        // ⚡ 幂等性检查
                        String msgId = msg.getKey() + "-" + msg.getBody() + "-" + msg.getPartition();  // 简化ID
                        if (PROCESSED_IDS.contains(msgId)) {
                          /*  System.out.println("[幂等] 跳过重复消息: " + msgId);
                            // 仍然要提交偏移量，避免卡住
                            c.commitOffset(partition, CONSUMER_ID, msg.getOffset());*/

                            System.out.println("[幂等] 跳过重复消息: " + msgId + ", offset=" + msg.getOffset());
                            c.commitOffset(partition, CONSUMER_ID, msg.getOffset());
                            continue;
                        }

                        // 业务处理（模拟）
                        System.out.println("[消费] 分区 -模拟业务处理" + partition + " → " + msg.getBody());
                        Thread.sleep(100);  // 模拟业务耗时

                      /*  // 处理成功：记录幂等ID + 提交偏移量
                        PROCESSED_IDS.add(msgId);
                        c.commitOffset(partition, CONSUMER_ID, msg.getOffset());*/

                        // 正常处理
                        PROCESSED_IDS.add(msgId);
                        c.commitOffset(partition, CONSUMER_ID, msg.getOffset());
                    }
                } catch (Exception e) {
                    System.err.println("[线程] 分区" + partition + " 异常: " + e.getMessage());
                }
            }).start();
        }

        Thread.sleep(Long.MAX_VALUE);
    }
}
