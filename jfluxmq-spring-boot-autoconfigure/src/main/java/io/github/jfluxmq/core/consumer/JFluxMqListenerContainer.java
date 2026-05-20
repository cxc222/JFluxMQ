package io.github.jfluxmq.core.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.jfluxmq.autoconfigure.JFluxMqProperties;
import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.core.annotation.JFluxMqListener;
import io.github.jfluxmq.core.dedup.DedupService;
import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.serializer.MessageSerializer;
import io.github.jfluxmq.core.tracing.JFluxMqTracer;
import io.github.jfluxmq.core.stream.DelayTransferTask;
import io.github.jfluxmq.core.stream.PelReprocessingTask;
import io.github.jfluxmq.core.stream.PelReprocessingTask.PelTopicConfig;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamCreateGroupArgs;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ReflectionUtils;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 所有 {@link JFluxMqListener} 注解方法的生命周期管理器。
 *
 * <p>在 {@link #start()} 内扫描已完全初始化的 Spring 上下文，
 * 为每个 endpoint 创建 {@link ConsumerWorker} 线程，并启动以下后台任务：
 * <ul>
 *   <li>{@link PelReprocessingTask}：定期（{@code pelReprocessIntervalMs}）XAUTOCLAIM
 *       超时未 ACK 的消息，进行重处理或转 DLQ</li>
 *   <li>{@link DelayTransferTask}：每 500ms 将 delay buffer 中到期的延迟消息转入 Stream</li>
 * </ul>
 *
 * <p>实现 {@link SmartLifecycle}（phase = {@link Integer#MAX_VALUE}），
 * 确保在 Spring 上下文完全就绪后才启动消费线程，关闭时优先停止。
 */
public class JFluxMqListenerContainer implements SmartLifecycle, ApplicationContextAware {

    private static final Logger log = LoggerFactory.getLogger(JFluxMqListenerContainer.class);

    /** 延迟转移任务的固定触发间隔（毫秒）。 */
    private static final long DELAY_TRANSFER_INTERVAL_MS = 500L;

    private final RedissonClient redissonClient;
    private final JFluxMqTemplate jFluxMqTemplate;
    private final MessageSerializer serializer;
    private final DedupService dedupService;
    private final JFluxMqProperties properties;
    private final ObjectMapper objectMapper;
    private final JFluxMqTracer jFluxMqTracer;

    private ApplicationContext applicationContext;
    private final List<JFluxMqListenerEndpoint> endpoints = new ArrayList<>();
    private final Map<String, ExecutorService> executors = new ConcurrentHashMap<>();
    private final Map<String, List<ConsumerWorker>> workers = new ConcurrentHashMap<>();

    /** PEL 重处理任务调度器（单线程）。 */
    private ScheduledExecutorService pelScheduler;
    /** 延迟消息转移任务调度器（单线程）。 */
    private ScheduledExecutorService delayScheduler;

    /** Consumer 实例全局计数器，跨 endpoint 自增，保证同一实例内索引唯一。 */
    private final AtomicInteger consumerIndex = new AtomicInteger(0);

    private volatile boolean running = false;

    public JFluxMqListenerContainer(RedissonClient redissonClient,
                                    JFluxMqTemplate jFluxMqTemplate,
                                    MessageSerializer serializer,
                                    DedupService dedupService,
                                    JFluxMqProperties properties,
                                    ObjectMapper objectMapper,
                                    JFluxMqTracer jFluxMqTracer) {
        this.redissonClient = redissonClient;
        this.jFluxMqTemplate = jFluxMqTemplate;
        this.serializer = serializer;
        this.dedupService = dedupService;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.jFluxMqTracer = jFluxMqTracer;
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    // -------------------------------------------------------------------------
    // SmartLifecycle
    // -------------------------------------------------------------------------

    @Override
    public void start() {
        if (running) {
            return;
        }

        // 1. 扫描所有 @JFluxMqListener 端点
        discoverEndpoints();

        // 2. 为每个 endpoint 的每个 priority stream 确保 Consumer Group 存在
        for (JFluxMqListenerEndpoint ep : endpoints) {
            for (Priority p : Priority.ORDERED) {
                String streamKey = jFluxMqTemplate.buildKey(ep.getTopic(), p);
                ensureGroupExists(streamKey);
            }
        }

        // 3. 启动每个 endpoint 的消费者线程
        endpoints.forEach(this::startEndpoint);

        // 4. 启动 PEL 重处理任务
        startPelReprocessingTask();

        // 5. 启动延迟消息转移任务
        startDelayTransferTask();

        running = true;
        log.info("JFluxMqListenerContainer 启动，共 {} 个 endpoint", endpoints.size());
    }

    @Override
    public void stop() {
        running = false;

        // 停止所有消费者线程
        workers.values().forEach(list -> list.forEach(ConsumerWorker::stop));
        executors.values().forEach(executor -> {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(properties.getShutdownTimeoutSeconds(),
                        TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        });

        // 停止 PEL 调度器
        shutdownScheduler(pelScheduler, "PelScheduler");
        // 停止 Delay 调度器
        shutdownScheduler(delayScheduler, "DelayScheduler");

        log.info("JFluxMqListenerContainer 已停止");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** 最后启动，确保业务 Bean 完全就绪后再开始消费。 */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    // -------------------------------------------------------------------------
    // 内部实现
    // -------------------------------------------------------------------------

    /**
     * 扫描 Spring 上下文，发现所有带 {@link JFluxMqListener} 注解的方法。
     */
    private void discoverEndpoints() {
        for (String beanName : applicationContext.getBeanDefinitionNames()) {
            Object bean;
            try {
                bean = applicationContext.getBean(beanName);
            } catch (Exception e) {
                continue;
            }
            Class<?> targetClass = AopUtils.getTargetClass(bean);
            ReflectionUtils.doWithMethods(targetClass, method -> {
                JFluxMqListener ann = AnnotationUtils.findAnnotation(method, JFluxMqListener.class);
                if (ann != null) {
                    JFluxMqListenerEndpoint ep = new JFluxMqListenerEndpoint(bean, method, ann);
                    endpoints.add(ep);
                    log.debug("发现监听端点: {}", ep);
                }
            }, method -> !method.isBridge() && !method.isSynthetic());
        }
    }

    /**
     * 确保指定 Stream key 上的 Consumer Group 已存在。
     *
     * <p>使用 {@code MKSTREAM} 选项，若 Stream 不存在则自动创建。
     * 若 Group 已存在，捕获含 "BUSYGROUP" 的异常并静默忽略。
     *
     * @param streamKey 目标 Stream key
     */
    private void ensureGroupExists(String streamKey) {
        try {
            RStream<String, String> stream = redissonClient.getStream(streamKey,
                    StringCodec.INSTANCE);
            stream.createGroup(StreamCreateGroupArgs
                    .name(properties.getGroupName())
                    .id(StreamMessageId.NEWEST)
                    .makeStream());
            log.debug("已创建 Consumer Group group={} streamKey={}", properties.getGroupName(),
                    streamKey);
        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
                // Group 已存在，忽略
                log.debug("Consumer Group 已存在 group={} streamKey={}", properties.getGroupName(),
                        streamKey);
            } else {
                log.error("创建 Consumer Group 失败 group={} streamKey={}",
                        properties.getGroupName(), streamKey, e);
            }
        }
    }

    /**
     * 为单个 endpoint 启动 concurrency 个 {@link ConsumerWorker} 线程。
     *
     * @param endpoint 监听端点元数据
     */
    private void startEndpoint(JFluxMqListenerEndpoint endpoint) {
        String topic = endpoint.getTopic();
        String hostname = resolveHostname();

        // 构建 HIGH → NORMAL → LOW 顺序的 Stream key 列表
        List<String> priorityKeys = new ArrayList<>();
        for (Priority p : Priority.ORDERED) {
            priorityKeys.add(jFluxMqTemplate.buildKey(topic, p));
        }

        // 死信 Stream key
        String dlqKey = properties.getKeyPrefix() + topic + properties.getDlqSuffix();

        int concurrency = endpoint.getConcurrency();
        String executorKey = topic + "#" + endpoint.getMethod().toGenericString();

        ExecutorService executor = Executors.newFixedThreadPool(
                concurrency, new NamedThreadFactory("jfluxmq-" + topic));

        List<ConsumerWorker> workerList = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            // Consumer 命名：{prefix}-{hostname}-{index}，同实例重启后名称不变
            int idx = consumerIndex.getAndIncrement();
            String consumerName = properties.getConsumerNamePrefix() + "-" + hostname + "-" + idx;

            ConsumerWorker worker = new ConsumerWorker(
                    redissonClient,
                    priorityKeys,
                    properties.getGroupName(),
                    consumerName,
                    dlqKey,
                    endpoint,
                    dedupService,
                    serializer,
                    jFluxMqTracer,
                    properties.getIdlePollIntervalMs());
            executor.submit(worker);
            workerList.add(worker);
        }

        executors.put(executorKey, executor);
        workers.put(executorKey, workerList);
        log.info("已启动 {} 个消费线程 topic={} group={} 优先级 Stream={}",
                concurrency, topic, properties.getGroupName(), priorityKeys);
    }

    /**
     * 构建并启动 PEL 重处理后台任务。
     */
    private void startPelReprocessingTask() {
        // 收集所有 topic 的 PEL 配置
        List<PelTopicConfig> pelConfigs = new ArrayList<>();
        for (JFluxMqListenerEndpoint ep : endpoints) {
            String topic = ep.getTopic();
            List<String> streamKeys = new ArrayList<>();
            for (Priority p : Priority.ORDERED) {
                streamKeys.add(jFluxMqTemplate.buildKey(topic, p));
            }
            String dlqKey = properties.getKeyPrefix() + topic + properties.getDlqSuffix();
            int maxRetries = ep.getRetryTimes();
            pelConfigs.add(new PelTopicConfig(streamKeys, dlqKey, maxRetries));
        }

        PelReprocessingTask pelTask = new PelReprocessingTask(
                redissonClient,
                objectMapper,
                properties.getGroupName(),
                properties.getPelClaimTimeoutMs(),
                properties.getPelClaimBatchSize(),
                properties.getStreamMaxLen(),
                pelConfigs);

        pelScheduler = Executors.newSingleThreadScheduledExecutor(
                new NamedThreadFactory("jfluxmq-pel-reprocessor"));
        pelScheduler.scheduleWithFixedDelay(
                pelTask,
                properties.getPelReprocessIntervalMs(),
                properties.getPelReprocessIntervalMs(),
                TimeUnit.MILLISECONDS);
        log.info("PelReprocessingTask 已启动，间隔 {}ms", properties.getPelReprocessIntervalMs());
    }

    /**
     * 构建并启动延迟消息转移后台任务。
     */
    private void startDelayTransferTask() {
        // 收集所有 delay buffer key 及其对应 Stream key
        List<String> delayBufferKeys = new ArrayList<>();
        Map<String, String> delayKeyToStreamKey = new HashMap<>();

        for (JFluxMqListenerEndpoint ep : endpoints) {
            String topic = ep.getTopic();
            for (Priority p : Priority.ORDERED) {
                String streamKey = jFluxMqTemplate.buildKey(topic, p);
                String delayKey = streamKey + ":delay";
                delayBufferKeys.add(delayKey);
                delayKeyToStreamKey.put(delayKey, streamKey);
            }
        }

        DelayTransferTask delayTask = new DelayTransferTask(
                redissonClient,
                delayBufferKeys,
                delayKeyToStreamKey,
                properties.getStreamMaxLen());

        delayScheduler = Executors.newSingleThreadScheduledExecutor(
                new NamedThreadFactory("jfluxmq-delay-transfer"));
        delayScheduler.scheduleWithFixedDelay(
                delayTask,
                DELAY_TRANSFER_INTERVAL_MS,
                DELAY_TRANSFER_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
        log.info("DelayTransferTask 已启动，间隔 {}ms", DELAY_TRANSFER_INTERVAL_MS);
    }

    /**
     * 优雅关闭调度器。
     *
     * @param scheduler 调度器（可为 null）
     * @param name      调度器名称（用于日志）
     */
    private void shutdownScheduler(ScheduledExecutorService scheduler, String name) {
        if (scheduler == null) {
            return;
        }
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(properties.getShutdownTimeoutSeconds(),
                    TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.debug("{} 已停止", name);
    }

    /**
     * 获取本机 hostname，失败时返回 "unknown"。
     *
     * @return hostname 字符串
     */
    private static String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown";
        }
    }

    // -------------------------------------------------------------------------
    // 线程工厂
    // -------------------------------------------------------------------------

    private static final class NamedThreadFactory implements ThreadFactory {
        private final String prefix;
        private final AtomicInteger seq = new AtomicInteger(0);

        NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, prefix + "-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        }
    }
}
