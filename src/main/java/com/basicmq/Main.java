package com.basicmq;


/**
 * @author: Linda
 * @date: 2026/6/23 17:23
 * @description:
 */

public class Main {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== 启动消费者 ===");
        // 启动消费者
        for (int partition : SimpleMQ.getPartitions()) {
            new Thread(() -> {
                System.out.println("[线程] 开始监听分区" + partition);
                while (true) {
                    Message msg = SimpleMQ.poll(partition);
                    if (msg == null) {
                        try { Thread.sleep(50); } catch (Exception e) {}
                        continue;
                    }
                    String name = Thread.currentThread().getName();
                    System.out.println("Thread name - "+ name +", [消费] 分区" + partition + " → " + msg.body);
                }
            }).start();
        }

        // 等待消费者线程启动
        Thread.sleep(100);

        System.out.println("\n=== 发送消息 ===");
        // 发送消息
        String[] orderIds = {"订单001", "订单001", "订单001", "订单002", "订单003"};
        String[] actions = {"创建", "支付", "发货", "创建", "创建"};

        for (int i = 0; i < orderIds.length; i++) {
            SimpleMQ.send(orderIds[i], orderIds[i] + ":" + actions[i]);
            Thread.sleep(50);
        }

        // 等待消费完成
        Thread.sleep(2000);
        System.out.println("\n=== 测试完成 ===");
    }
}
