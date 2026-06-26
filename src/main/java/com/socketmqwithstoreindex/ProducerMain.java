package com.socketmqwithstoreindex;


/**
 * @author: Linda
 * @date: 2026/6/23 18:06
 * @description: 生产者启动类 ProducerMain.java
 */

public class ProducerMain {
    public static void main(String[] args) throws Exception {
        System.out.println("=== 生产者启动 ===");

        try (MQClient client = new MQClient("localhost", 8888)) {
         /*   String[] orderIds = {"订单001", "订单001", "订单001", "订单002", "订单003"};
            String[] actions = {"创建", "支付", "发货", "创建", "创建"};*/

            String[] orderIds = {"订单004", "订单004", "订单004", "订单002", "订单003"};
            String[] actions = {"创建", "支付", "发货", "支付", "发货"};
/*
            String[] orderIds = {"订单006", "订单006", "订单006", "订单005", "订单007"};
            String[] actions = {"创建", "支付", "发货", "创建", "创建"};*/

          /*  String[] orderIds = {"订单001", "订单001", "订单001"};
            String[] actions = {"创建", "支付", "发货"};*/

            for (int i = 0; i < orderIds.length; i++) {
                MQClient.SendResult result = client.send(orderIds[i], orderIds[i] + ":" + actions[i]);
                System.out.println("[发送] key=" + orderIds[i] + " → 分区" + result.partition + " , result status is "+ result.status);
                Thread.sleep(500);
            }
        }

        System.out.println("=== 消息发送完成 ===");
    }
}
