# JFluxMq — 基于 Redis Streams 的轻量级 MQ Spring Boot Starter

JFluxMq 将 Redis 变成一个生产可用的消息队列，无需引入 Kafka、RabbitMQ 等额外中间件。它封装了 [Redisson](https://github.com/redisson/redisson) 的 `RStream` / `RDelayedQueue` 原语，暴露 Spring 风格的 API：生产端使用 `JFluxMqTemplate`，消费端通过 `@JFluxMqListener` 注解声明式消费。

---

## 架构背景

### 为什么选择 Redis 而不是专业 MQ？

| 场景 | JFluxMq 的适配度 |
|---|---|
| 服务已依赖 Redis，不想引入额外组件 | 非常适合 |
| 消息吞吐量中等（< 5 万条/秒/主题） | 足以覆盖大多数微服务场景 |
| 可接受至少投递一次（at-least-once）语义 | 与 Redis Streams + Consumer Group 原生语义吻合 |
| 需要延迟消息但不想引入调度器 | 原生支持，通过 Redisson `RDelayedQueue` + delay buffer |
| 需要 ACK 机制保证消费不丢失 | Redis Streams PEL + XAUTOCLAIM 自动恢复 |

> 若需要精确一次（exactly-once）、高吞吐分区消费或长期消息回放，建议使用 Apache Kafka 或 RabbitMQ。

### 内部架构

```
生产端                                Redis（Streams）                   消费端线程池
──────────                            ────────────────────               ──────────────────────
JFluxMqTemplate.send()  ──XADD──►  jfluxmq:{topic}:HIGH      ◄──XREADGROUP──  ConsumerWorker × N
                                    jfluxmq:{topic}               GROUP jfluxmq    │
                                    jfluxmq:{topic}:LOW                            │
                                                                     ┌─── 去重检查（SETNX + TTL）
                                                                     │         │
                                                                     │         └── 重复则 XACK 跳过
                                                                     │
                                                                     └─── 调用 @JFluxMqListener 方法
                                                                               │
                                                                         ┌─────┴──── 成功 → XACK
                                                                         │
                                                                   失败则重试（≤ retryTimes 次）
                                                                         │
                                                                   超出重试次数 → DLQ Stream + XACK
                                                                   jfluxmq:{topic}.dlq

延迟消息流程（sendDelayed）：
JFluxMqTemplate.sendDelayed()  ──RDelayedQueue──►  {streamKey}:delay（辅助 deque）
                                                           │
                                               DelayTransferTask（每 500ms）
                                                           │ RPOP + XADD
                                                           ▼
                                                  jfluxmq:{topic} Stream（正常消费）

PEL 恢复流程（宕机恢复）：
PelReprocessingTask（每 30s）  ──XAUTOCLAIM──►  超时未 ACK 的 PEL 消息
                                                     │
                                    ┌────────────────┴────────────────┐
                                    │ retryCount + 1 <= maxRetries     │ retryCount + 1 > maxRetries
                                    ▼                                  ▼
                            更新 retryCount 后                   XADD 到 DLQ + XACK
                           XADD 回原 Stream + XACK
```

**队列存储** — Redis `Streams`，通过 Redisson `RStream<String, String>` 操作。消息以单字段 `"p"` = JSON 字符串存储，降低 Redis 内存占用。

**Consumer Group** — 同一 Group 内多个 Consumer 竞争消费（队列语义），高优先级 Stream 有消息时优先轮询。

**延迟消息** — Redisson `RDelayedQueue` 内部使用有序集合（ZSet）暂存消息，到期后由 Redisson 自动推入辅助 deque（`{streamKey}:delay`），再由 `DelayTransferTask` 每 500ms 转入 Stream。

**消息去重** — 基于 `messageId` 的 Redis `SETNX + TTL`，通过 Redisson `RBucket.setIfAbsent` 保证原子性。

**重试与死信队列（DLQ）** — 消费失败后在当前线程内按配置间隔重试，重试耗尽后 XADD 原始 JSON 到 `jfluxmq:{topic}.dlq` Stream，然后 XACK 原消息。

**PEL 自动恢复** — `PelReprocessingTask` 定期（默认 30s）通过 XAUTOCLAIM 认领超时（默认 60s）未 ACK 的消息，自动重入队或转 DLQ。

**消费者生命周期** — `JFluxMqListenerContainer` 实现 `SmartLifecycle`（phase = `MAX_VALUE`），确保在 Spring 上下文完全就绪后才启动消费线程，关闭时优先于业务 Bean 停止。

---

## 最低要求

| 依赖 | 最低版本 |
|---|---|
| Java | 17 |
| Spring Boot | 3.2.x |
| Redis | 7.0（需支持 XAUTOCLAIM） |
| Redisson | 3.27.x |

> 不支持 Spring Boot 2.x / Java 11。本项目使用 `jakarta.*` 命名空间及 Spring Boot 3 的 `AutoConfiguration.imports` 机制。
> Redis Streams Consumer Group 及 XAUTOCLAIM 命令要求 Redis 7.0+。

---

## 兼容性矩阵

| JFluxMq 版本 | Spring Boot | Redisson | Java | Redis |
|---|---|---|---|---|
| 1.0.x | 3.2 – 3.x | 3.27+ | 17+ | 7.0+ |

---

## 快速开始

### 1. 添加依赖

```xml

<dependency>
    <groupId>io.github.jfluxmq</groupId>
    <artifactId>jfluxmq-spring-boot-starter</artifactId>
    <version>1.0.0-SNAPSHOT</version>
</dependency>
```

Starter 已传递依赖 `redisson-spring-boot-starter`，无需单独引入 Redisson。

### 2. 配置 Redis 连接

```yaml
# application.yml
spring:
  data:
    redis:
      host: localhost
      port: 6379
      # password: your-password
      # database: 0
```

`jfluxmq.*` 配置项均有默认值，开箱即用，无需额外配置。

### 3. 发送消息（生产端）

```java
@Service
public class OrderService {

    private final JFluxMqTemplate jFluxMq;

    public OrderService(JFluxMqTemplate jFluxMq) {
        this.jFluxMq = jFluxMq;
    }

    public void placeOrder(Order order) {
        // 自动生成 messageId，返回值即为 messageId，可用于追踪
        String messageId = jFluxMq.send("order-queue", order);
    }

    public void placeOrderWithId(Order order) {
        // 指定 messageId，配合去重实现幂等生产
        jFluxMq.send("order-queue", order, "order-" + order.orderId());
    }

    public void placeOrderWithHeaders(Order order) {
        // 携带自定义头信息
        jFluxMq.send("order-queue", order, Map.of("priority", "HIGH", "region", "CN"));
    }

    public void scheduleOrder(Order order) {
        // 延迟 30 秒后消息才对消费端可见（经 delay buffer 转入 Stream）
        jFluxMq.sendDelayed("order-queue", order, 30, TimeUnit.SECONDS);
    }
}
```

### 4. 消费消息（消费端）

```java
@Component
public class OrderConsumer {

    /**
     * 接收完整消息信封 JFluxMessage<T>，可访问 messageId、headers、retryCount 等元数据。
     * 3 个并发线程，开启去重（1 小时内同一 messageId 只处理一次），失败最多重试 3 次。
     */
    @JFluxMqListener(
        topic          = "order-queue",
        concurrency    = 3,
        dedupEnabled   = true,
        dedupTtlSeconds = 3600,
        retryTimes     = 3,
        retryDelayMs   = 1000
    )
    public void onOrder(JFluxMessage<Order> message) {
        Order order = message.payload();
        String msgId = message.messageId();
        // 业务处理 ...
    }

    /**
     * 简化签名：只接收反序列化后的 payload，适合不需要元数据的场景。
     */
    @JFluxMqListener(topic = "notification-queue")
    public void onNotification(Notification notification) {
        // 业务处理 ...
    }
}
```

---

## 配置项说明

### 全局配置（`jfluxmq.*`）

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `jfluxmq.enabled` | `true` | 总开关，设为 `false` 时禁用所有生产者和消费者 |
| `jfluxmq.key-prefix` | `jfluxmq:` | Redis key 命名空间前缀，用于多业务共享 Redis 时隔离 |
| `jfluxmq.dlq-suffix` | `.dlq` | 死信 Stream 后缀，死信 key = `{prefix}{topic}{suffix}` |
| `jfluxmq.group-name` | `jfluxmq` | Consumer Group 名称，同 Group 内多 Consumer 竞争消费 |
| `jfluxmq.consumer-name-prefix` | `jfluxmq` | Consumer 名称前缀，完整名 = `{prefix}-{hostname}-{index}` |
| `jfluxmq.pel-claim-timeout-ms` | `60000` | XAUTOCLAIM 超时阈值（毫秒），超时未 ACK 的消息将被认领重处理 |
| `jfluxmq.pel-claim-batch-size` | `100` | XAUTOCLAIM 每批处理数量 |
| `jfluxmq.pel-reprocess-interval-ms` | `30000` | PEL 重处理任务触发间隔（毫秒） |
| `jfluxmq.stream-max-len` | `100000` | Stream 最大长度（近似裁剪 MAXLEN ~），`0` 表示不限制 |
| `jfluxmq.idle-poll-interval-ms` | `50` | 三个优先级 Stream 均无新消息时的轮询等待时间（毫秒） |
| `jfluxmq.shutdown-timeout-seconds` | `30` | 优雅关闭等待时长（秒） |

### 消费端注解配置（`@JFluxMqListener`）

| 属性 | 默认值 | 说明 |
|---|---|---|
| `topic` | _（必填）_ | 监听的队列名称 |
| `concurrency` | `1` | 消费线程数，同一 topic 多线程竞争消费（负载均衡） |
| `dedupEnabled` | `false` | 是否开启基于 `messageId` 的去重 |
| `dedupTtlSeconds` | `86400` | 去重 key 的过期时间（秒），默认 24 小时 |
| `retryTimes` | `3` | 消费失败后的最大重试次数，0 表示不重试 |
| `retryDelayMs` | `1000` | 重试间隔（毫秒） |

---

## Redis Streams 机制说明

### Consumer Group：单 Group 多 Consumer 竞争消费

JFluxMq 在启动时为每个 topic 的三个优先级 Stream 自动创建（或复用）同名 Consumer Group（默认 `jfluxmq`）。同一 Group 内的多个 Consumer 以竞争方式消费消息：

- 每条消息只被 Group 内一个 Consumer 读取（`XREADGROUP COUNT 1`）
- 多实例部署时，所有实例的 Consumer 共属同一 Group，天然实现负载均衡
- Consumer 命名规则：`{consumerNamePrefix}-{hostname}-{index}`，跨实例唯一，同实例重启后 index 不变

```
实例 A                          实例 B
Consumer jfluxmq-node1-0        Consumer jfluxmq-node2-0
Consumer jfluxmq-node1-1        Consumer jfluxmq-node2-1
                \                     /
                 ── Consumer Group jfluxmq ──
                          │
                    jfluxmq:order-queue（Stream）
```

### ACK 机制：处理后确认，Crash 消息留 PEL

每条通过 `XREADGROUP` 读取的消息会进入 Consumer 的 PEL（Pending Entry List）：

- **处理成功** → 执行 `XACK`，消息从 PEL 移除
- **重试耗尽后转 DLQ** → 先 XADD 到 DLQ Stream，再 XACK 原消息
- **Consumer Crash** → 消息留在 PEL，不会丢失，等待 PEL 重处理任务恢复

### PEL Reprocessing：XAUTOCLAIM 超时恢复

`PelReprocessingTask` 每隔 `pelReprocessIntervalMs`（默认 30s）运行一次，使用独立 Consumer `jfluxmq-reprocessor` 调用 `XAUTOCLAIM` 认领超过 `pelClaimTimeoutMs`（默认 60s）仍未 ACK 的消息：

- `retryCount + 1 <= maxRetries` → 更新 `retryCount` 字段后 XADD 回原 Stream + XACK
- `retryCount + 1 > maxRetries` → XADD 到 DLQ Stream + XACK

分页处理：nextId 从 `0-0` 开始，直到回到 MIN（全部扫描完毕）。

### 延迟消息：delay buffer + DelayTransferTask 转入 Stream

由于 Redisson `RDelayedQueue` 只支持 `RBlockingQueue` / `RBlockingDeque` 作为目标，无法直接写入 `RStream`，因此延迟消息采用两阶段转移：

```
sendDelayed()
    │
    └── RDelayedQueue.offer(json, delay, unit)
              目标 deque key = {streamKey}:delay
                       │（到期后 Redisson 自动推入 deque）
                       ▼
              {streamKey}:delay（RBlockingDeque）
                       │
              DelayTransferTask（每 500ms）
              循环 RPOP → XADD 到 streamKey
                       ▼
              jfluxmq:{topic}（Stream）← 正常 XREADGROUP 消费
```

### Consumer 命名：{prefix}-{hostname}-{index}，跨实例唯一

Consumer 命名采用 `{consumerNamePrefix}-{hostname}-{index}` 格式：

- `hostname`：通过 `InetAddress.getLocalHost().getHostName()` 获取，区分不同物理/容器节点
- `index`：同一实例内从 0 递增，区分同实例的并发 Consumer
- **重启恢复**：相同实例重启后，hostname 和 index 不变，Consumer 重新读取自己 PEL 中的遗留消息（`drainOwnPel`）

---

## 优先级消费

### 设计原理

JFluxMq 采用**多 Stream 分级**方案：每个优先级对应独立的 Redis Stream，消费端按 HIGH → NORMAL → LOW 顺序 `XREADGROUP`，高优先级 Stream 有消息时必然优先被消费。

```
Redis 中的 Stream key：
  jfluxmq:order-queue:HIGH   ← Priority.HIGH
  jfluxmq:order-queue        ← Priority.NORMAL（与旧版本 key 一致，向后兼容）
  jfluxmq:order-queue:LOW    ← Priority.LOW
```

**向后兼容**：不传 `Priority` 参数时默认使用 `NORMAL`，其 key 与旧版本完全一致，存量消息无需迁移。

### 发送带优先级的消息

```java
// 默认 NORMAL（与旧版本行为相同）
jFluxMq.send("order-queue", order);

// 高优先级：VIP 订单、紧急操作
jFluxMq.send("order-queue", order, Priority.HIGH);

// 低优先级：批量补单、后台异步任务
jFluxMq.send("order-queue", order, Priority.LOW);

// 组合：指定 messageId + 高优先级（幂等 + 优先）
jFluxMq.send("order-queue", order, "order-" + order.orderId(), Priority.HIGH);

// 延迟 10 秒后以高优先级投递（经 delay buffer 转入 Stream）
jFluxMq.sendDelayed("order-queue", order, 10, TimeUnit.SECONDS, Priority.HIGH);
```

### 消费端无需修改

`@JFluxMqListener` 自动监听该 topic 的全部三个优先级 Stream，高优先级消息会被优先取出，无需额外配置：

```java
@JFluxMqListener(topic = "order-queue", concurrency = 3)
public void onOrder(JFluxMessage<Order> message) {
    // 无论消息以何种优先级发送，都由此方法处理
    // 高优先级消息在三个 Stream 均有消息时会先被消费
}
```

### 饥饿问题

若高优先级消息持续涌入，低优先级消息可能长时间得不到消费（优先级饥饿）。应对策略：
- **业务层控制**：对低优先级消息设置超时告警，超时后升级为 NORMAL 重新入队；
- **独立消费者**：为 LOW 单独注册一个 `@JFluxMqListener`（不同 bean），保证低优先级有专属消费线程。

### 空闲轮询间隔

三个 Stream 均无新消息时，消费线程休眠 `jfluxmq.idle-poll-interval-ms`（默认 50ms）后再次轮询。按需调整：

```yaml
jfluxmq:
  idle-poll-interval-ms: 20   # 消息延迟更低，CPU 消耗略高
  # idle-poll-interval-ms: 200  # 对延迟不敏感的离线任务场景
```

---

## 进阶用法

### 多主题竞争消费（负载均衡）

同一 topic 上注册多个 `@JFluxMqListener` 方法（或多实例部署），它们共同竞争消费消息，自动负载均衡。**这是队列语义（非发布订阅）。**

### 自定义序列化器

默认使用 Spring 上下文中的 `ObjectMapper` 进行 JSON 序列化。如需替换（如 Protobuf），注册自己的 `MessageSerializer` Bean 即可：

```java
@Bean
public MessageSerializer messageSerializer() {
    return new MyProtobufMessageSerializer();
}
```

### 自定义去重策略

```java
@Bean
public DedupService dedupService(DataSource ds) {
    // 例如用数据库实现持久化去重
    return (topic, messageId, ttl) -> {
        // INSERT IGNORE INTO dedup_log ...
        return inserted;
    };
}
```

### 仅生产端模式（禁用消费者）

```yaml
jfluxmq:
  enabled: false
```

或在启动类排除自动配置：

```java
@SpringBootApplication(exclude = JFluxMqAutoConfiguration.class)
```

### 查看死信队列

死信队列是普通的 Redis Stream，可直接用任意 Redis 客户端查看：

```bash
# 查看死信消息（不消费）
redis-cli XRANGE jfluxmq:order-queue.dlq - + COUNT 100

# 重新投递（手动将 DLQ 消息 XADD 回原 Stream）
redis-cli XRANGE jfluxmq:order-queue.dlq - + COUNT 1
# 取出 p 字段值后 XADD 到 jfluxmq:order-queue
```

---

## 测试支持

在测试 scope 引入测试 Starter：

```xml

<dependency>
    <groupId>io.github.jfluxmq</groupId>
    <artifactId>jfluxmq-spring-boot-starter-test</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <scope>test</scope>
</dependency>
```

`@JFluxMqTest` 注解会将 `JFluxMqTemplate` 替换为内存实现 `MockJFluxMqTemplate`，并阻止消费者线程启动，**测试无需本地 Redis**。

```java
@SpringBootTest
@JFluxMqTest
class OrderServiceTest {

    @Autowired
    private MockJFluxMqTemplate mockTemplate;

    @Autowired
    private OrderService orderService;

    @BeforeEach
    void setUp() {
        mockTemplate.reset(); // 每个用例前清空捕获记录
    }

    @Test
    void placeOrder_shouldEnqueueMessage() {
        orderService.placeOrder(new Order("o1", "商品A", 2, BigDecimal.TEN, LocalDateTime.now()));

        // 断言至少发送了一条消息
        mockTemplate.assertSent("order-queue");

        // 断言消息内容
        var msg = mockTemplate.getMessages("order-queue").get(0);
        assertThat(msg.payload()).isInstanceOf(Order.class);
        assertThat(msg.topic()).isEqualTo("order-queue");
    }

    @Test
    void vipOrder_shouldBeHighPriority() {
        orderService.placeVipOrder(order);

        mockTemplate.assertSent("order-queue", Priority.HIGH);
        // NORMAL / LOW 队列应为空
        assertThat(mockTemplate.getMessages("order-queue", Priority.NORMAL)).isEmpty();
    }
}
```

### 集成测试（真实 Redis）

使用 [Testcontainers](https://java.testcontainers.org/) 启动临时 Redis 容器：

```java
@SpringBootTest
@Testcontainers
class OrderConsumerIT {

    @Container
    static RedisContainer redis =
        new RedisContainer(DockerImageName.parse("redis:7-alpine"));

    @DynamicPropertySource
    static void redisProps(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", redis::getFirstMappedPort);
    }

    @Autowired
    private JFluxMqTemplate jFluxMqTemplate;

    @Test
    void consumer_shouldProcessMessage() throws InterruptedException {
        jFluxMqTemplate.send("order-queue", new Order(...));
        // 等待消费者处理 ...
        TimeUnit.SECONDS.sleep(2);
        // 验证业务侧效果
    }
}
```

---

## 模块说明

```
jfluxmq-spring-boot/
├── jfluxmq-spring-boot-autoconfigure       核心实现（Spring Boot 自动装配）
├── jfluxmq-spring-boot-starter             便捷依赖：autoconfigure + redisson-spring-boot-starter
├── jfluxmq-spring-boot-test-autoconfigure  测试支持：MockJFluxMqTemplate、@JFluxMqTest
├── jfluxmq-spring-boot-starter-test        测试便捷依赖：test-autoconfigure + spring-boot-starter-test
└── jfluxmq-spring-boot-samples             可运行示例（需本地 Redis 7.0+）
```

## 项目结构

```
jfluxmq-spring-boot-autoconfigure/src/main/java/io/github/jfluxmq/
│
├── autoconfigure/
│   ├── JFluxMqAutoConfiguration.java   Spring Boot 自动装配入口，条件化注册所有 Bean
│   └── JFluxMqProperties.java          全局配置项（前缀 jfluxmq.*），含 Stream、PEL、追踪等参数
│
└── core/
    ├── JFluxMqTemplate.java            生产端模板：send / sendDelayed，支持优先级和延迟
    │
    ├── annotation/
    │   └── JFluxMqListener.java        消费端注解：声明 topic、并发数、去重、重试等
    │
    ├── message/
    │   ├── JFluxMessage.java           消息信封 Record：messageId、payload、headers、retryCount
    │   └── Priority.java               优先级枚举：HIGH / NORMAL / LOW，含消费轮询顺序
    │
    ├── consumer/
    │   ├── JFluxMqListenerContainer.java  SmartLifecycle 容器：扫描注解、创建线程、管理生命周期
    │   ├── ConsumerWorker.java            单线程消费者：XREADGROUP 轮询 → 去重 → 调用 → ACK / DLQ
    │   └── JFluxMqListenerEndpoint.java   注解元数据解析：payloadType、usesJFluxMessage 推断
    │
    ├── stream/
    │   ├── PelReprocessingTask.java    后台任务：XAUTOCLAIM 认领超时 PEL，重入队或转 DLQ
    │   └── DelayTransferTask.java      后台任务：每 500ms RPOP delay deque → XADD 到 Stream
    │
    ├── dedup/
    │   ├── DedupService.java           去重接口：tryAcquire(topic, messageId, ttl)
    │   └── RedisDedupService.java      Redis SETNX + TTL 实现（Redisson RBucket.setIfAbsent）
    │
    ├── serializer/
    │   ├── MessageSerializer.java              序列化接口：serialize / deserialize
    │   ├── JacksonMessageSerializer.java       Jackson 实现，支持泛型 JFluxMessage<T> 反序列化
    │   └── JFluxMqSerializationException.java  序列化异常
    │
    └── tracing/
        ├── JFluxMqTracer.java              追踪接口 + 内联 NOOP 实现（零开销默认）
        ├── MicrometerJFluxMqTracer.java    Micrometer Tracing 实现（Spring Boot Actuator 方式）
        └── OpenTelemetryJFluxMqTracer.java OTel API 实现（opentelemetry-javaagent 方式）

jfluxmq-spring-boot-test-autoconfigure/src/main/java/io/github/jfluxmq/test/
├── JFluxMqTest.java                        测试注解：替换 Template 为 Mock，禁止消费者启动
├── autoconfigure/
│   └── JFluxMqTestAutoConfiguration.java  注册 MockJFluxMqTemplate，排除消费容器
└── mock/
    └── MockJFluxMqTemplate.java            内存版 Template：按 topic + priority 捕获消息，提供断言 API
```

---

## OpenTelemetry 追踪

JFluxMq 通过 **Micrometer Tracing** 接入 OpenTelemetry，无额外代码侵入，按需引入依赖即可激活。

JFluxMq 支持两种接入方式，按优先级自动选择：

| 优先级 | 方式 | 激活条件 |
|---|---|---|
| 1 | Spring Boot Actuator + micrometer-tracing | classpath 有 `micrometer-tracing` 且 Spring 上下文有 `Tracer`/`Propagator` bean |
| 2 | **opentelemetry-javaagent.jar（无侵入）** | classpath 有 `opentelemetry-api`（agent 自动注入）且无 micrometer-tracing |
| 3 | NOOP | 以上条件均不满足，零开销透明 |

### 方式一：javaagent（业务项目零依赖）

业务项目 `pom.xml` 无需添加任何 OTel / Micrometer 依赖，只需在启动命令加 `-javaagent`：

```bash
java -javaagent:/path/to/opentelemetry-javaagent.jar \
     -Dotel.service.name=your-service \
     -Dotel.exporter.otlp.endpoint=http://localhost:4318 \
     -jar your-app.jar
```

javaagent 启动时会将 `opentelemetry-api` 注入到应用 classloader，JFluxMq 通过 `GlobalOpenTelemetry.get()` 接入 agent 提供的全局 OTel 实例，自动完成 trace context 的注入与提取。

### 方式二：Spring Boot Actuator + micrometer-tracing

**1. 引入 Micrometer Tracing + OTLP 导出器（或 Zipkin / Jaeger）**

```xml
<!-- micrometer-tracing 桥接到 OTel SDK -->
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-tracing-bridge-otel</artifactId>
</dependency>
<!-- OTLP 导出器（连接 Jaeger / Tempo / Collector） -->
<dependency>
    <groupId>io.opentelemetry</groupId>
    <artifactId>opentelemetry-exporter-otlp</artifactId>
</dependency>
<!-- Spring Boot Actuator（提供 Tracer + Propagator bean） -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

**2. 配置导出端点（方式二）**

```yaml
management:
  tracing:
    sampling:
      probability: 1.0   # 1.0 = 全量采样，生产建议 0.1
  otlp:
    tracing:
      endpoint: http://localhost:4318/v1/traces
```

Spring 上下文检测到 `Tracer` + `Propagator` bean 后，自动注册 `MicrometerJFluxMqTracer`，无需任何代码改动。

### 追踪行为

| 阶段 | Span 名称 | Kind | 关键 Tag |
|---|---|---|---|
| 发送（`send` / `sendDelayed`） | `jfluxmq send` | PRODUCER | `messaging.system`, `messaging.destination.name`, `jfluxmq.priority`, `messaging.message_id` |
| 消费（监听方法执行期间） | `jfluxmq consume` | CONSUMER | `messaging.system`, `messaging.destination.name`, `messaging.message_id` |

**跨进程传播**：生产端将 W3C `traceparent` / `tracestate` 写入消息 `headers`，消费端从 `headers` 还原父 context，producer span 与 consumer span 在 Jaeger / Zipkin 中形成完整调用链。

### 未引入 micrometer-tracing 时

追踪功能完全透明，退回到零开销的 NOOP 实现，不影响任何现有功能。

---

## 运行示例

```bash
# 启动 Redis 7.0+
docker run -d -p 6379:6379 redis:7-alpine

# 编译并运行示例
./mvnw -pl jfluxmq-spring-boot-samples spring-boot:run
```

启动后观察日志，可以看到 `OrderProducer` 每 5 秒发送一条订单消息，`OrderConsumer` 的 3 个并发线程通过 `XREADGROUP` 竞争消费。

---

## License

Apache License 2.0
