package com.simplemq;


import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

//完整的测试用例，演示分区路由、顺序消费、持久化、手动ACK。
public class Main {
    private static final String TOPIC = "order";
    private static final int PARTITION_COUNT = 3;

    public static void main(String[] args) throws IOException, InterruptedException {
        System.out.println("========== Simple MQ 启动 ==========\n");

        // 1. 初始化：创建分区和存储
        MessageQueue[] queues = new MessageQueue[PARTITION_COUNT];
        for (int i = 0; i < PARTITION_COUNT; i++) {
            queues[i] = new MessageQueue(TOPIC, i);
        }

        // 2. 创建生产者并注册所有分区
        Producer producer = new Producer();
        for (int i = 0; i < PARTITION_COUNT; i++) {
            producer.registerQueue(TOPIC, i, queues[i]);
        }

        // 3. 创建消费者组，每个分区一个消费者线程（保证顺序）
        ExecutorService consumerPool = Executors.newFixedThreadPool(PARTITION_COUNT);
        Consumer[] consumers = new Consumer[PARTITION_COUNT];
        for (int i = 0; i < PARTITION_COUNT; i++) {
            consumers[i] = new Consumer("group-order", TOPIC, i, queues[i]);
            consumerPool.submit(consumers[i]);
        }

        // 4. 生产者发送消息（模拟订单生命周期）
        System.out.println("\n========== 发送消息 ==========");
        String[] orderIds = {"ORD-001", "ORD-001", "ORD-002", "ORD-003", "ORD-001", "ORD-004"};
        String[] actions = {"创建订单", "支付订单", "创建订单", "创建订单", "发货订单", "创建订单"};

        for (int i = 0; i < orderIds.length; i++) {
            String key = orderIds[i];
            String body = key + ":" + actions[i];
            producer.send(TOPIC, key, body);
            Thread.sleep(10);  // 模拟发送间隔
        }

        System.out.println("\n========== 消息发送完成，等待消费 ==========");
        Thread.sleep(3000);  // 等待消费者处理

        // 5. 演示持久化和重启恢复：关闭并重新启动消费者
        System.out.println("\n========== 模拟系统重启，重新消费 ==========");
        for (Consumer c : consumers) {
            c.stop();
        }
        consumerPool.shutdown();
        consumerPool.awaitTermination(2, TimeUnit.SECONDS);

        // 重新创建消费者，从偏移量恢复
        ExecutorService newConsumerPool = Executors.newFixedThreadPool(PARTITION_COUNT);
        for (int i = 0; i < PARTITION_COUNT; i++) {
            // 注意：这里新建Consumer时会从OffsetManager恢复偏移量
            Consumer newConsumer = new Consumer("group-order", TOPIC, i, queues[i]);
            newConsumerPool.submit(newConsumer);
        }

        Thread.sleep(2000);
        newConsumerPool.shutdown();

        // 6. 关闭资源
        for (MessageQueue q : queues) {
            q.close();
        }

        System.out.println("\n========== 测试完成 ==========");
    }
}