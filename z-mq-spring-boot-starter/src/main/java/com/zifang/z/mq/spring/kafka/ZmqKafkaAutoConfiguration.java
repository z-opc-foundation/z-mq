package com.zifang.z.mq.spring.kafka;

import com.zifang.z.mq.kafka.GroupCoordinator;
import com.zifang.z.mq.kafka.KafkaBackend;
import com.zifang.z.mq.kafka.KafkaConfig;
import com.zifang.z.mq.kafka.KafkaServer;
import com.zifang.z.mq.spring.autoconfigure.ZmqAutoConfiguration;
import com.zifang.z.mq.spring.properties.ZmqProperties;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.Map;

/**
 * Z-MQ Kafka 兼容网关自动配置.
 * <p>
 * 默认关闭（{@code zmq.kafka.enabled=false}），显式开启后装配：
 * <ul>
 *   <li>{@link KafkaConfig}：监听地址/端口、advertised 地址、自动建 Topic 等；</li>
 *   <li>{@link GroupCoordinator}：消费组协调器；</li>
 *   <li>{@link KafkaBackend}：按 {@code zmq.kafka.backend} 选择容器内 Broker 后端或远程客户端后端，
 *       并可按 {@code topic-prefix}/{@code topic-mapping} 做 Topic 映射；</li>
 *   <li>{@link KafkaServer}：随 Spring 生命周期启动/停止；若容器内 BrokerController 已带有
 *       KafkaServer，默认直接复用，避免端口冲突与重复启动。</li>
 * </ul>
 */
@AutoConfiguration
@AutoConfigureAfter(ZmqAutoConfiguration.class)
@ConditionalOnClass({KafkaServer.class, KafkaConfig.class})
@ConditionalOnProperty(prefix = "zmq.kafka", name = "enabled", havingValue = "true", matchIfMissing = false)
@EnableConfigurationProperties({ZmqProperties.class, ZmqKafkaProperties.class})
public class ZmqKafkaAutoConfiguration {

    private static final Logger log = LogManager.getLogger(ZmqKafkaAutoConfiguration.class);

    private static final String BROKER_CONTROLLER_CLASS = "com.zifang.z.mq.broker.BrokerController";
    private static final String BROKER_KAFKA_BACKEND_CLASS = "com.zifang.z.mq.broker.kafka.BrokerKafkaBackend";

    private final ApplicationContext applicationContext;
    private final ZmqKafkaProperties properties;
    private final ZmqProperties zmqProperties;

    public ZmqKafkaAutoConfiguration(ApplicationContext applicationContext,
                                     ZmqKafkaProperties properties,
                                     ZmqProperties zmqProperties) {
        this.applicationContext = applicationContext;
        this.properties = properties;
        this.zmqProperties = zmqProperties;
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaConfig zmqKafkaConfig() {
        KafkaConfig config = new KafkaConfig();
        config.setHost(properties.getHost());
        config.setPort(properties.getPort());
        config.setAdvertisedHost(properties.getAdvertisedHost());
        config.setAdvertisedPort(properties.getAdvertisedPort());
        config.setBrokerId(properties.getBrokerId());
        config.setClusterId(properties.getClusterId());
        config.setAutoCreateTopics(properties.isAutoCreateTopics());
        config.setDefaultPartitions(properties.getDefaultPartitions());
        config.setMaxFetchRecords(properties.getMaxFetchRecords());
        log.info("ZMQ Kafka gateway config: host={} port={} advertised={}:{} backend={} autoCreateTopics={}",
                config.getHost(), config.getPort(), config.getAdvertisedHost(),
                properties.getAdvertisedPort(), properties.getBackend(), config.isAutoCreateTopics());
        return config;
    }

    @Bean
    @ConditionalOnMissingBean
    public GroupCoordinator zmqKafkaGroupCoordinator() {
        return new GroupCoordinator(properties.getGroupJoinWaitMs());
    }

    @Bean
    @ConditionalOnMissingBean(KafkaBackend.class)
    public KafkaBackend zmqKafkaBackend() {
        KafkaBackend delegate = resolveBackend();
        if (hasTopicMapping()) {
            log.info("ZMQ Kafka gateway topic mapping enabled: prefix='{}' mapping={}",
                    properties.getTopicPrefix(), properties.getTopicMapping());
            return new TopicMappingKafkaBackend(delegate, properties.getTopicMapping(), properties.getTopicPrefix());
        }
        return delegate;
    }

    @Bean(initMethod = "start", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(KafkaServer.class)
    public KafkaServer zmqKafkaServer(KafkaConfig config, KafkaBackend backend, GroupCoordinator coordinator) {
        Object brokerController = findBrokerController();
        if (brokerController != null) {
            KafkaServer existing = brokerKafkaServer(brokerController);
            if (existing != null) {
                if (properties.isReuseBrokerServer()) {
                    log.info("ZMQ Kafka gateway reuses KafkaServer owned by BrokerController "
                            + "(boundPort={}, running={})", existing.getBoundPort(), existing.isRunning());
                    return existing;
                }
                if (existing.isRunning() && properties.getPort() > 0
                        && properties.getPort() == existing.getBoundPort()) {
                    throw new IllegalStateException("zmq.kafka.port=" + properties.getPort()
                            + " conflicts with KafkaServer already started by BrokerController; "
                            + "set zmq.kafka.reuse-broker-server=true or choose another port");
                }
            }
        }
        log.info("ZMQ Kafka gateway assembling KafkaServer: host={} port={} backend={}",
                config.getHost(), config.getPort(), backend.getClass().getSimpleName());
        return new KafkaServer(config, backend, coordinator);
    }

    private boolean hasTopicMapping() {
        return StringUtils.hasText(properties.getTopicPrefix())
                || (properties.getTopicMapping() != null && !properties.getTopicMapping().isEmpty());
    }

    private KafkaBackend resolveBackend() {
        ZmqKafkaProperties.BackendMode mode = properties.getBackend() == null
                ? ZmqKafkaProperties.BackendMode.AUTO : properties.getBackend();
        Object brokerController = findBrokerController();
        switch (mode) {
            case PROVIDED:
                throw new IllegalStateException(
                        "zmq.kafka.backend=provided requires an application-provided KafkaBackend bean");
            case BROKER:
                return brokerKafkaBackend(brokerController);
            case CLIENT:
                return newClientBackend();
            case AUTO:
            default:
                if (brokerController != null) {
                    return brokerKafkaBackend(brokerController);
                }
                return newClientBackend();
        }
    }

    private KafkaBackend newClientBackend() {
        String namesrvAddr = StringUtils.hasText(properties.getNamesrvAddr())
                ? properties.getNamesrvAddr().trim()
                : (zmqProperties == null ? null : zmqProperties.getNamesrvAddr());
        if (!StringUtils.hasText(namesrvAddr)) {
            throw new IllegalStateException(
                    "No Kafka backend available: configure zmq.kafka.namesrv-addr (or zmq.namesrv-addr), "
                            + "or provide a KafkaBackend bean / BrokerController");
        }
        String clientId = "ZMQ_KAFKA_GATEWAY_" + System.currentTimeMillis();
        log.info("ZMQ Kafka gateway using remote client backend: namesrv={}", namesrvAddr);
        return new ClientKafkaBackend(namesrvAddr.trim(), clientId);
    }

    private KafkaBackend brokerKafkaBackend(Object brokerController) {
        if (brokerController == null) {
            throw new IllegalStateException("zmq.kafka.backend=broker requires a BrokerController bean in the context");
        }
        try {
            ClassLoader cl = getClass().getClassLoader();
            Class<?> controllerClass = ClassUtils.forName(BROKER_CONTROLLER_CLASS, cl);
            Class<?> backendClass = ClassUtils.forName(BROKER_KAFKA_BACKEND_CLASS, cl);
            Constructor<?> ctor = backendClass.getConstructor(controllerClass);
            KafkaBackend backend = (KafkaBackend) ctor.newInstance(brokerController);
            log.info("ZMQ Kafka gateway using BrokerController backend");
            return backend;
        } catch (Throwable t) {
            throw new IllegalStateException("Failed to create BrokerKafkaBackend from BrokerController", t);
        }
    }

    private Object findBrokerController() {
        try {
            ClassLoader cl = applicationContext.getClassLoader();
            if (cl == null) {
                cl = getClass().getClassLoader();
            }
            Class<?> controllerClass = ClassUtils.forName(BROKER_CONTROLLER_CLASS, cl);
            @SuppressWarnings({"rawtypes", "unchecked"})
            Map<String, Object> beans = (Map) applicationContext.getBeansOfType(controllerClass);
            if (beans != null && !beans.isEmpty()) {
                return beans.values().iterator().next();
            }
        } catch (ClassNotFoundException | LinkageError e) {
            // Broker 模块不在 classpath：按远程 client 后端处理
            log.debug("BrokerController not present on classpath, skip broker backend reuse");
        } catch (Throwable t) {
            log.debug("Lookup BrokerController failed: {}", t.getMessage());
        }
        return null;
    }

    private KafkaServer brokerKafkaServer(Object brokerController) {
        try {
            Method getter = brokerController.getClass().getMethod("getKafkaServer");
            Object server = getter.invoke(brokerController);
            if (server instanceof KafkaServer) {
                return (KafkaServer) server;
            }
        } catch (Throwable t) {
            log.debug("BrokerController.getKafkaServer lookup failed: {}", t.getMessage());
        }
        return null;
    }
}
