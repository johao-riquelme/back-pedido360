package com.pedidos360.backend_pedidos360.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaTopicConfig {

    public static final String TOPIC_PEDIDOS = "pedidos-eventos";
    public static final String TOPIC_PAGOS = "pagos-eventos";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${pedidos360.kafka.topic.partitions:3}")
    private int partitions;

    @Value("${pedidos360.kafka.topic.replicas:1}")
    private int replicas;

    @Value("${pedidos360.kafka.topic.pedidos.retention-ms:604800000}")
    private long pedidosRetentionMs;

    @Value("${pedidos360.kafka.topic.pagos.retention-ms:2592000000}")
    private long pagosRetentionMs;

    @Bean
    public KafkaAdmin kafkaAdmin() {

        Map<String, Object> configs = new HashMap<>();

        configs.put(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        return new KafkaAdmin(configs);
    }

    @Bean
    public NewTopic pedidosEventosTopic() {

        return TopicBuilder.name(TOPIC_PEDIDOS)
                .partitions(partitions)
                .replicas(replicas)
                .config(
                        TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(pedidosRetentionMs)
                )
                .config(
                        TopicConfig.CLEANUP_POLICY_CONFIG,
                        TopicConfig.CLEANUP_POLICY_DELETE
                )
                .build();
    }

    @Bean
    public NewTopic pagosEventosTopic() {

        return TopicBuilder.name(TOPIC_PAGOS)
                .partitions(partitions)
                .replicas(replicas)
                .config(
                        TopicConfig.RETENTION_MS_CONFIG,
                        String.valueOf(pagosRetentionMs)
                )
                .build();
    }
}