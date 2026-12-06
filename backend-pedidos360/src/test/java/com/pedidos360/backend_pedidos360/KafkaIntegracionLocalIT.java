package com.pedidos360.backend_pedidos360;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.pedidos360.backend_pedidos360.config.KafkaConfig;
import com.pedidos360.backend_pedidos360.config.KafkaTopicConfig;
import com.pedidos360.backend_pedidos360.model.EventoPedido;
import com.pedidos360.backend_pedidos360.model.EventoPago;
import com.pedidos360.backend_pedidos360.service.KafkaProducerService;
import com.pedidos360.backend_pedidos360.service.KafkaConsumerService;
import com.pedidos360.backend_pedidos360.service.AuditoriaKafkaService;

import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@SpringBootTest(
    classes = KafkaIntegracionLocalIT.ConfiguracionPrueba.class,
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = {
        "spring.kafka.bootstrap-servers=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094",
        "spring.kafka.consumer.bootstrap-servers=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094",
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "spring.kafka.consumer.enable-auto-commit=false",
        "spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer",
        "spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer",
        "spring.kafka.consumer.properties.spring.json.trusted.packages=com.pedidos360.backend_pedidos360.model",
        "spring.kafka.listener.auto-startup=true",
        "spring.kafka.listener.ack-mode=record",
        "spring.kafka.listener.concurrency=1",
        "pedidos360.kafka.topic.partitions=3",
        "pedidos360.kafka.topic.replicas=3",
        "pedidos360.kafka.topic.pedidos.retention-ms=604800000",
        "pedidos360.kafka.topic.pagos.retention-ms=2592000000"
    }
)
@DirtiesContext
class KafkaIntegracionLocalIT {

    private static final String ID_PRUEBA =
            UUID.randomUUID().toString().substring(0, 8);

    @DynamicPropertySource
    static void configurarGrupos(DynamicPropertyRegistry registry) {

        registry.add(
                "KAFKA_PEDIDOS_GROUP",
                () -> "pedidos360-prueba-pedidos-" + ID_PRUEBA
        );

        registry.add(
                "KAFKA_PAGOS_GROUP",
                () -> "pedidos360-prueba-pagos-" + ID_PRUEBA
        );
    }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration(KafkaAutoConfiguration.class)
    @Import({
        KafkaConfig.class,
        KafkaTopicConfig.class,
        KafkaProducerService.class,
        KafkaConsumerService.class
    })
    static class ConfiguracionPrueba {

        @Bean
        AuditoriaKafkaService auditoriaKafkaService() {

            AuditoriaKafkaService auditoria =
                    mock(AuditoriaKafkaService.class);

            when(auditoria.registrar(
                    anyString(),
                    anyInt(),
                    anyLong(),
                    anyString(),
                    anyString(),
                    anyString(),
                    anyDouble()
            )).thenReturn(1);

            return auditoria;
        }
    }

    @Autowired
    private KafkaProducerService productor;

    @Autowired
    private AuditoriaKafkaService auditoria;

    @Test
    void debePublicarYConsumirEventosDePedidosYPagos() {

        String pedidoId = "PRUEBA-PEDIDO-" + ID_PRUEBA;
        String referenciaPago = "PRUEBA-PAGO-" + ID_PRUEBA;

        Long orderId = 999999L;

        EventoPedido pedido = new EventoPedido(
                pedidoId,
                "PRUEBA",
                15000.0
        );

        EventoPago pago = new EventoPago(
                referenciaPago,
                orderId,
                15000.0,
                "PRUEBA"
        );

        System.out.println(
                "\n========== PRUEBA DE INTEGRACION KAFKA =========="
        );

        productor.enviarEvento(pedidoId, pedido);

        productor.enviarEventoPago(
                orderId.toString(),
                pago
        );

        ArgumentCaptor<Integer> particionPedido =
                ArgumentCaptor.forClass(Integer.class);

        ArgumentCaptor<Long> offsetPedido =
                ArgumentCaptor.forClass(Long.class);

        verify(auditoria, timeout(60000).times(1)).registrar(
                eq(KafkaTopicConfig.TOPIC_PEDIDOS),
                particionPedido.capture(),
                offsetPedido.capture(),
                eq(pedidoId),
                eq(pedidoId),
                eq("PRUEBA"),
                eq(15000.0)
        );

        ArgumentCaptor<Integer> particionPago =
                ArgumentCaptor.forClass(Integer.class);

        ArgumentCaptor<Long> offsetPago =
                ArgumentCaptor.forClass(Long.class);

        verify(auditoria, timeout(60000).times(1)).registrar(
                eq(KafkaTopicConfig.TOPIC_PAGOS),
                particionPago.capture(),
                offsetPago.capture(),
                eq(orderId.toString()),
                eq(referenciaPago),
                eq("PRUEBA"),
                eq(15000.0)
        );

        assertTrue(
                particionPedido.getValue() >= 0
                && particionPedido.getValue() < 3
        );

        assertTrue(
                particionPago.getValue() >= 0
                && particionPago.getValue() < 3
        );

        assertTrue(offsetPedido.getValue() >= 0);

        assertTrue(offsetPago.getValue() >= 0);

        System.out.println("\n[OK] EVENTO DE PEDIDO");

        System.out.println("Topico: pedidos-eventos");

        System.out.println(
                "Particion: " + particionPedido.getValue()
        );

        System.out.println(
                "Offset: " + offsetPedido.getValue()
        );

        System.out.println(
                "Pedido: " + pedidoId
        );

        System.out.println("\n[OK] EVENTO DE PAGO");

        System.out.println("Topico: pagos-eventos");

        System.out.println(
                "Particion: " + particionPago.getValue()
        );

        System.out.println(
                "Offset: " + offsetPago.getValue()
        );

        System.out.println(
                "Referencia: " + referenciaPago
        );

        System.out.println(
                "\n[OK] PRODUCTORES Y CONSUMIDORES FUNCIONALES"
        );

        System.out.println(
                "[OK] AUDITORIA SIMULADA - SIN CONEXION A NEON"
        );

        System.out.println(
                "================================================\n"
        );
    }
}