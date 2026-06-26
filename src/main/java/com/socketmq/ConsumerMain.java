package com.socketmq;



import java.util.List;


/**
 * @author: Linda
 * @date: 2026/6/23 18:07
 * @description: 消费者启动类 ConsumerMain.java
 */
public class ConsumerMain {
    public static void main(String[] args) throws Exception {
        System.out.println("=== 消费者启动 ===");

        try (MQClient client = new MQClient("localhost", 8888)) {

            List<Integer> partitions = client.getPartitions();
            System.out.println("分区列表: " + partitions);

            // 每个分区启动一个消费线程
            for (int partition : partitions) {
                new Thread(() -> {
                    try (MQClient c = new MQClient("localhost", 8888)) {
                        System.out.println("[线程] 开始监听分区" + partition);
                        while (true) {
                            Message msg = c.consume(partition);
                            if (msg == null) {
                                Thread.sleep(100);
                                continue;
                            }

                            System.out.println("[消费] 分区" + partition + " → " + msg.body);
                        }
                    } catch (Exception e) {
                        System.err.println("[线程] 分区" + partition + " 异常: " + e.getMessage());
                    }
                }).start();
            }

            // 让主线程一直等待
            Thread.sleep(Long.MAX_VALUE);
        }
    }
}
