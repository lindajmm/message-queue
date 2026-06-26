package com.basicmq;


/**
 * @author: Linda
 * @date: 2026/6/23 16:47
 * @description:
 */

public class Producer {
    public static void main(String[] args) {
        // 模拟发送订单消息
        String[] orderIds = {"订单001", "订单001", "订单001", "订单002", "订单003"};
        String[] actions = {"创建", "支付", "发货", "创建", "创建"};

        for (int i = 0; i < orderIds.length; i++) {
            SimpleMQ.send(orderIds[i], orderIds[i] + ":" + actions[i]);
        }
    }
}
