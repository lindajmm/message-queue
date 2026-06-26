package com.socketmqwithstoreindex;


import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;

public class MQServer {
    private static final int PORT = 8888;
    private static final String TOPIC = "order";
    private static final int PARTITION_COUNT = 3;

    // 每个分区对应一个存储引擎
    private static final Map<Integer, MessageStore> STORES = new ConcurrentHashMap<>();
    // 内存缓存（加速消费）
    private static final Map<Integer, BlockingQueue<Message>> CACHE = new ConcurrentHashMap<>();

    // 记录消费者进度（暂时用内存，后面会升级为持久化）
    private static final Map<String, Long> consumerOffsets = new ConcurrentHashMap<>();

    private static final OffsetStore OFFSET_STORE;

    static {
        try {
            OFFSET_STORE = new OffsetStore();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        try {
            for (int i = 0; i < PARTITION_COUNT; i++) {
                STORES.put(i, new MessageStore(TOPIC, i));
                CACHE.put(i, new LinkedBlockingQueue<>());
                // 从磁盘恢复已有的消息到缓存
                MessageStore store = STORES.get(i);
                long offset = 0;
                while (true) {
                    Message msg = store.read(offset);
                    if (msg == null) break;
                    CACHE.get(i).offer(msg);
                    offset++;
                }
                System.out.println("[Broker] 分区" + i + " 恢复 " + offset + " 条消息");
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        System.out.println("[Broker] 初始化完成，分区数: " + PARTITION_COUNT);
    }

    public static void main(String[] args) throws IOException {
        System.out.println("[Broker] 启动，监听端口 " + PORT);
        try (ServerSocket server = new ServerSocket(PORT)) {
            while (true) {
                Socket client = server.accept();
                System.out.println("[Broker] 新客户端连接: " + client.getRemoteSocketAddress());
                new Thread(() -> handleClient(client)).start();
            }
        }
    }

    private static void handleClient(Socket socket) {
        try (ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {

            while (true) {
                String command = in.readUTF();

                if ("SEND".equals(command)) {
                    String key = in.readUTF();
                    String body = in.readUTF();
                    handleSend(key, body, out);

                } else if ("CONSUME".equals(command)) {
                    int partition = in.readInt();
                    String consumerId = in.readUTF();  // 消费者标识
                    handleConsume(partition, consumerId, out);

                } else if ("GET_PARTITIONS".equals(command)) {
                    out.writeObject(new ArrayList<>(STORES.keySet()));
                    out.flush();

                } else if ("COMMIT_OFFSET".equals(command)) {
                    int partition = in.readInt();
                    String consumerId = in.readUTF();
                    long offset = in.readLong();
//                    System.out.println("****COMMIT_OFFSET  the consumerIs is " + consumerId + "partttion is "+ partition + ",offset is "+ offset);
//                    OFFSET_STORE.commitOffset(consumerId, partition, offset);


                    // 检查保存前的状态
                    long before = OFFSET_STORE.getOffset(consumerId, partition);
//                    System.out.println("保存前偏移量: " + before);

                    OFFSET_STORE.commitOffset(consumerId, partition, offset);

                    // 检查保存后的状态
                    long after = OFFSET_STORE.getOffset(consumerId, partition);
//                    System.out.println("保存后偏移量: " + after);

                    // ✅ 同时更新内存缓存（可选，加速查询）
                    consumerOffsets.put(consumerId + "-" + partition, offset + 1);

                    out.writeUTF("OK");
                    out.flush();
                }else if ("GET_OFFSET".equals(command)) {
                    int partition = in.readInt();
                    String consumerId = in.readUTF();
//                    long offset = consumerOffsets.getOrDefault(consumerId + "-" + partition, 0L);

                    // ✅ 改用 OFFSET_STORE（持久化存储）
                    long offset = OFFSET_STORE.getOffset(consumerId, partition);
//                    System.out.println("****GET_OFFSET  the consumerIs is " + consumerId + "partttion is "+ partition +",offset is "+ offset);

                    out.writeLong(offset);
                    out.flush();

                } else if ("CLOSE".equals(command)) {
                    break;
                }
            }
        } catch (EOFException e) {
            System.out.println("[Broker] 客户端断开连接");
        } catch (Exception e) {
            System.err.println("[Broker] 处理请求异常: " + e.getMessage());
        }
    }

    private static void handleSend(String key, String body, ObjectOutputStream out) throws IOException {
       /* int partition = Math.abs(key.hashCode()) % PARTITION_COUNT;
        Message msg = new Message(key, body);
        msg.partition = partition;
*/
        try{
            // ✅ 确保取模正确
            int partition = Math.abs(key.hashCode()) % PARTITION_COUNT;
            Message msg = new Message(key, body);
//            msg.partition = partition;
            msg.setPartition(partition);

            // 1. 写入磁盘（持久化）
            long offset = STORES.get(partition).append(msg);

            // 2. 加入内存缓存（加速消费）
            CACHE.get(partition).offer(msg);


            out.writeUTF("OK");
            out.writeInt(partition);
            out.writeLong(offset);
            out.flush();
        }catch (Exception e){
            System.err.println("[Broker] handleSend 异常: " + e.getMessage());
            e.printStackTrace();
            // ✅ 发生异常时也返回错误信息
            out.writeUTF("ERROR");
            out.flush();
        }
    }

 /*   private static void handleConsume(int partition, String consumerId, ObjectOutputStream out) throws IOException {
        // 从缓存取（热数据）
        Message msg = CACHE.get(partition).poll();

        if (msg == null) {
//            // 缓存没有，尝试从磁盘读（冷数据）
//            long nextOffset = consumerOffsets.getOrDefault(consumerId + "-" + partition, 0L);

            // 从持久化的偏移量存储读取
            long nextOffset = OFFSET_STORE.getOffset(consumerId, partition);

            msg = STORES.get(partition).read(nextOffset);
//            System.out.println("handleConsume 获取到的msg is "+ msg);
            if (msg != null) {
                // ✅ 确保从磁盘读取的消息 offset 正确
                msg.setOffset(nextOffset);
                // 读到后放入缓存
                CACHE.get(partition).offer(msg);
            }
        }

        if (msg == null) {
            out.writeUTF("EMPTY");
        } else {
            out.writeUTF("MSG");
            out.writeObject(msg);
            System.out.println("[Broker] 分区" + partition + " 消息被消费: " + msg.getBody()  + ", offset is "+ msg.getOffset());
        }
        out.flush();
    }*/

    //只读磁盘，不经过缓存
   private static void handleConsume(int partition, String consumerId, ObjectOutputStream out) throws IOException {
        long nextOffset = OFFSET_STORE.getOffset(consumerId, partition);
        System.out.println("[Broker] handleConsume: partition=" + partition + ", nextOffset=" + nextOffset);

        Message msg = STORES.get(partition).read(nextOffset);

        if (msg == null) {
            System.out.println("[Broker] 没有消息，返回 EMPTY");
            out.writeUTF("EMPTY");
        } else {
            msg.setOffset(nextOffset);
            out.writeUTF("MSG");
            out.writeObject(msg);
            System.out.println("[Broker] 发送消息: " + msg.getBody() + ", offset=" + msg.getOffset());
        }
        out.flush();
    }
/*
    private static void handleConsume(int partition, String consumerId, ObjectOutputStream out) throws IOException {
        long nextOffset = OFFSET_STORE.getOffset(consumerId, partition);

        // ✅ 验证1：打印 CACHE 内容
        System.out.println("[Broker] ===== 分区" + partition + " CACHE 内容 =====");
        int index = 0;
        for (Message m : CACHE.get(partition)) {
            System.out.println("  [" + index++ + "] offset=" + m.getOffset() + ", body=" + m.getBody());
        }
        System.out.println("[Broker] =================================");

        // ✅ 验证2：检查是否有过期消息
        for (Message m : CACHE.get(partition)) {
            if (m.getOffset() < nextOffset) {
                System.out.println("[Broker] ⚠️ 过期消息: offset=" + m.getOffset() + " < " + nextOffset);
            }
        }

        // ✅ 验证3：尝试从 CACHE 取消息，检查 offset
        Message msg = CACHE.get(partition).poll();
        if (msg != null && msg.getOffset() < nextOffset) {
            System.out.println("[Broker] ⚠️ 从 CACHE 取到了过期消息，丢弃: offset=" + msg.getOffset());
            msg = null;  // 丢弃
        }

        if (msg == null) {
            // ✅ 验证4：从磁盘读取，检查是否重复
            msg = STORES.get(partition).read(nextOffset);
            if (msg != null) {
                // 检查 CACHE 中是否已有相同的 offset
                boolean exists = CACHE.get(partition).stream()
                        .anyMatch(m -> m.getOffset() == nextOffset);
                if (exists) {
                    System.out.println("[Broker] ⚠️ CACHE 中已有 offset=" + nextOffset + "，不重复放入");
                } else {
                    msg.setOffset(nextOffset);
                    CACHE.get(partition).offer(msg);
                    System.out.println("[Broker] 从磁盘读取并放入 CACHE: offset=" + nextOffset);
                }
            }
        }

        // ... 发送消息 ...
        if (msg == null) {
            out.writeUTF("EMPTY");
        } else {
            out.writeUTF("MSG");
            out.writeObject(msg);
            System.out.println("[Broker] 分区" + partition + " 消息被消费: " + msg.getBody()  + ", offset is "+ msg.getOffset());
        }
        out.flush();
    }*/
}

