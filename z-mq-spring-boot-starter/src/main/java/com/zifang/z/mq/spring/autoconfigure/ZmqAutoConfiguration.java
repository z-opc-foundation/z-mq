package com.zifang.z.mq.spring.autoconfigure;

import com.zifang.z.mq.client.consumer.ConsumeConcurrentlyStatus;
import com.zifang.z.mq.client.consumer.DefaultMQPushConsumer;
import com.zifang.z.mq.client.consumer.MessageListener;
import com.zifang.z.mq.client.consumer.idempotent.BoundedIdempotentStore;
import com.zifang.z.mq.client.consumer.idempotent.IdempotentStore;
import com.zifang.z.mq.client.producer.DefaultMQProducer;
import com.zifang.z.mq.common.message.MessageExt;
import com.zifang.z.mq.spring.listener.ZmqListener;
import com.zifang.z.mq.spring.properties.ZmqProperties;
import com.zifang.z.mq.spring.template.ZmqTemplate;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Z-MQ Spring Boot 自动配置.
 * <p>
 * 自动完成:
 * <ul>
 *   <li>创建 DefaultMQProducer + ZmqTemplate Bean</li>
 *   <li>扫描 @ZmqListener 注解方法, 创建 DefaultMQPushConsumer 订阅</li>
 *   <li>管理所有 Producer / Consumer 的生命周期</li>
 * </ul>
 */
@Configuration
@ConditionalOnClass(DefaultMQProducer.class)
@ConditionalOnProperty(prefix = "zmq", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ZmqProperties.class)
public class ZmqAutoConfiguration {

    private static final Logger log = LogManager.getLogger(ZmqAutoConfiguration.class);

    @Autowired
    private ZmqProperties properties;

    @Autowired
    private ApplicationContext applicationContext;

    /** 所有创建的 Consumer (用于 shutdown). */
    private final List<DefaultMQPushConsumer> managedConsumers = new ArrayList<>();

    /** Consumer 实例缓存: group → Consumer (同一 group 共享一个 Consumer). */
    private final ConcurrentHashMap<String, DefaultMQPushConsumer> consumerCache = new ConcurrentHashMap<>();

    /** 已启动的 Consumer group. */
    private final java.util.Set<String> startedGroups = java.util.Collections.synchronizedSet(new java.util.HashSet<>());

    // ===== Producer =====

    @Bean(initMethod = "start", destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    public DefaultMQProducer zmqProducer() {
        DefaultMQProducer producer = new DefaultMQProducer(properties.getProducer().getGroup());
        producer.setNamesrvAddr(properties.getNamesrvAddr());
        producer.setSendMsgTimeoutMillis(properties.getProducer().getSendTimeoutMillis());
        producer.setDefaultTopicQueueNums(properties.getProducer().getDefaultTopicQueueNums());
        producer.setClientId("SPRING_" + properties.getProducer().getGroup() + "_" + System.currentTimeMillis());
        log.info("ZMQ Producer configured: group={}, namesrv={}",
                properties.getProducer().getGroup(), properties.getNamesrvAddr());
        return producer;
    }

    @Bean
    @ConditionalOnMissingBean
    public ZmqTemplate zmqTemplate(DefaultMQProducer producer) {
        return new ZmqTemplate(producer);
    }

    // ===== 消费幂等 (最终一致性配套) =====

    /**
     * 默认进程内有界幂等账本。
     * <p>
     * 业务方声明自己的 {@link IdempotentStore} Bean（推荐落库实现）时本 Bean 退位。
     * 仅在 {@code zmq.consumer.idempotent-enabled=true} 时生效。
     */
    @Bean
    @ConditionalOnMissingBean(IdempotentStore.class)
    @ConditionalOnProperty(prefix = "zmq.consumer", name = "idempotent-enabled", havingValue = "true")
    public IdempotentStore zmqIdempotentStore() {
        return new BoundedIdempotentStore(properties.getConsumer().getIdempotentMaxEntries());
    }

    /** 判定"这个 @ZmqListener 方法是否走幂等包装"：总开关开 + 拿得到账本. */
    private boolean idempotentActive() {
        return properties.getConsumer().isIdempotentEnabled()
                && applicationContext.getBeanNamesForType(IdempotentStore.class).length > 0;
    }

    // ===== Consumer: @ZmqListener 扫描 =====

    @PostConstruct
    public void registerListeners() {
        if (!properties.isEnabled()) {
            return;
        }

        // 扫描所有 Bean 中带 @ZmqListener 的方法
        String[] beanNames = applicationContext.getBeanDefinitionNames();
        for (String beanName : beanNames) {
            Object bean = applicationContext.getBean(beanName);
            Class<?> clazz = bean.getClass();
            // 处理 CGLIB 代理
            if (clazz.getName().contains("$")) {
                clazz = clazz.getSuperclass();
            }

            for (Method method : clazz.getDeclaredMethods()) {
                ZmqListener listener = method.getAnnotation(ZmqListener.class);
                if (listener != null) {
                    registerListenerBean(bean, method, listener);
                }
            }
        }
    }

    private void registerListenerBean(Object bean, Method method, ZmqListener listener) {
        String topic = listener.topic();
        String group = StringUtils.hasText(listener.consumerGroup())
                ? listener.consumerGroup()
                : properties.getConsumer().getGroup();

        DefaultMQPushConsumer consumer = consumerCache.computeIfAbsent(group, g -> {
            try {
                DefaultMQPushConsumer c = new DefaultMQPushConsumer(g);
                c.setNamesrvAddr(properties.getNamesrvAddr());
                c.setPullIntervalMillis(properties.getConsumer().getPullIntervalMillis());
                c.setPullBatchSize(properties.getConsumer().getPullBatchSize());
                c.setClientId("SPRING_" + g + "_" + System.currentTimeMillis());
                return c;
            } catch (Exception e) {
                throw new IllegalStateException("Failed to create consumer for group: " + g, e);
            }
        });

        // 注册监听: 使用 method 反射回调
        method.setAccessible(true);
        final boolean useIdempotent = idempotentActive();
        final IdempotentStore idempotentStore = useIdempotent
                ? applicationContext.getBean(IdempotentStore.class) : null;
        final long idempotentExpireMillis = properties.getConsumer().getIdempotentExpireMillis();
        consumer.subscribe(topic, new MessageListener.Concurrently() {
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(MessageExt[] msgs, com.zifang.z.mq.client.consumer.MessageQueueContext ctx) {
                for (MessageExt msg : msgs) {
                    // 幂等判定（先判后行）：重复消息直接跳过，成功后由消费逻辑决定撤账时机由包装层处理
                    String idemKey = null;
                    if (useIdempotent) {
                        idemKey = BoundedIdempotentStore.defaultKeyOf(
                                msg.getTopic(), null, msg.getMsgId());
                        if (idemKey != null && !idempotentStore.putIfAbsent(idemKey, idempotentExpireMillis)) {
                            log.info("Duplicate message skipped by idempotent store: topic={} msgId={}",
                                    msg.getTopic(), msg.getMsgId());
                            continue;
                        }
                    }
                    try {
                        Class<?>[] paramTypes = method.getParameterTypes();
                        Object[] args;
                        if (paramTypes.length == 0) {
                            args = new Object[]{};
                        } else if (paramTypes[0] == String.class) {
                            args = new Object[]{new String(msg.getBody(), StandardCharsets.UTF_8)};
                        } else if (paramTypes[0] == byte[].class) {
                            args = new Object[]{msg.getBody()};
                        } else if (paramTypes[0] == MessageExt.class) {
                            args = new Object[]{msg};
                        } else {
                            args = new Object[]{new String(msg.getBody(), StandardCharsets.UTF_8)};
                        }
                        method.invoke(bean, args);
                    } catch (Exception e) {
                        // 消费失败撤账：给下一次重投留机会
                        if (idemKey != null) {
                            try {
                                idempotentStore.remove(idemKey);
                            } catch (Exception removeErr) {
                                log.warn("Idempotent store remove failed: key={}", idemKey, removeErr);
                            }
                        }
                        log.error("ZmqListener invoke failed: topic={} method={}", topic, method.getName(), e);
                    }
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        });

        managedConsumers.add(consumer);
        log.info("ZmqListener registered: topic={} group={} method={}.{}",
                topic, group, bean.getClass().getSimpleName(), method.getName());

        // 确保 consumer 已启动 (每个 group 只启动一次)
        if (startedGroups.add(group)) {
            try {
                consumer.start();
            } catch (Exception e) {
                log.error("Failed to start consumer for group: {}", group, e);
            }
        }
    }

    @PreDestroy
    public void shutdownConsumers() {
        for (DefaultMQPushConsumer consumer : managedConsumers) {
            try {
                consumer.shutdown();
            } catch (Exception e) {
                log.warn("Consumer shutdown failed", e);
            }
        }
        log.info("All ZMQ managed consumers shutdown (count={})", managedConsumers.size());
    }
}
