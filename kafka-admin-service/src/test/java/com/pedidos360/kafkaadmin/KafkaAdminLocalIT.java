
package com.pedidos360.kafkaadmin;

import java.util.UUID;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
    "spring.kafka.bootstrap-servers=127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094",
    "pedidos360.kafka.topic.partitions=3",
    "pedidos360.kafka.topic.replicas=3",
    "PEDIDOS360_KAFKA_ADMIN_OIDS=admin-prueba-local",
    "KAFKA_ADMIN_REQUIRED_SCOPE=Orders.Read"
})
@AutoConfigureMockMvc
class KafkaAdminLocalIT {

    @Autowired
    private MockMvc mockMvc;

    // Identidad administrativa simulada para las pruebas.

    private RequestPostProcessor administrador() {

        return jwt()
                .jwt(token -> token.claim(
                        "oid", "admin-prueba-local"))
                .authorities(
                        new SimpleGrantedAuthority(
                                "SCOPE_Orders.Read"));
    }

    // Reintentar solamente si Kafka devuelve 404.
    // Cualquier otro error hace fallar la prueba.

    private void actualizarConReintentos(
            String ruta, String contenido) throws Exception {

        int maxIntentos = 20;

        for (int intento = 1; intento <= maxIntentos; intento++) {

            var resultado = mockMvc.perform(
                    put(ruta)
                            .with(administrador())
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(contenido)
            );

            int codigo = resultado.andReturn()
                    .getResponse()
                    .getStatus();

            if (codigo != 404 || intento == maxIntentos) {

                resultado.andExpect(status().isOk());
                return;
            }

            System.out.println(
                    "[TEST] Esperando metadatos de Kafka. Intento "
                    + intento + "/" + maxIntentos
            );

            Thread.sleep(500);
        }
    }

    // Verificar directamente la configuracion real de Kafka.

    private void verificarConfiguracion(
            String topico,
            int particionesEsperadas,
            long retencionEsperada) throws Exception {

        try (Admin admin = Admin.create(Map.of(
                "bootstrap.servers",
                "127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094",
                "request.timeout.ms", "5000",
                "default.api.timeout.ms", "10000"
        ))) {

            ConfigResource recurso = new ConfigResource(
                    ConfigResource.Type.TOPIC, topico);

            for (int intento = 1; intento <= 20; intento++) {

                try {

                    var descripcion = admin
                            .describeTopics(List.of(topico))
                            .allTopicNames()
                            .get()
                            .get(topico);

                    var configuracion = admin
                            .describeConfigs(List.of(recurso))
                            .all()
                            .get()
                            .get(recurso);

                    String retencion = configuracion
                            .get("retention.ms").value();

                    boolean particionesCorrectas =
                            descripcion.partitions().size()
                                    == particionesEsperadas;

                    boolean replicasCorrectas =
                            descripcion.partitions().stream()
                                    .allMatch(p ->
                                            p.replicas().size() == 3
                                            && p.isr().size() == 3);

                    boolean retencionCorrecta =
                            retencion.equals(
                                    String.valueOf(retencionEsperada));

                    if (particionesCorrectas
                            && replicasCorrectas
                            && retencionCorrecta) {

                        System.out.println(
                                "\n========== EVIDENCIA KAFKA ==========");

                        System.out.println("Topico: " + topico);

                        System.out.println(
                                "Particiones: "
                                + descripcion.partitions().size());

                        System.out.println(
                                "Factor de replicacion: 3");

                        System.out.println(
                                "Retencion ms: " + retencion);

                        for (var particion : descripcion.partitions()) {

                            System.out.println(
                                    "Particion: " + particion.partition()
                                    + " | Lider: " + particion.leader().id()
                                    + " | Replicas: "
                                    + particion.replicas().stream()
                                            .map(n -> n.id()).toList()
                                    + " | ISR: "
                                    + particion.isr().stream()
                                            .map(n -> n.id()).toList()
                            );
                        }

                        System.out.println(
                                "[TEST OK] Configuracion real verificada");

                        System.out.println(
                                "=====================================\n");

                        return;
                    }

                } catch (ExecutionException e) {

                    if (!(e.getCause()
                            instanceof UnknownTopicOrPartitionException)) {
                        throw e;
                    }
                }

                Thread.sleep(500);
            }

            fail("Kafka no alcanzo la configuracion esperada: "
                    + topico);
        }
    }

    // PRUEBA 1: Solicitud sin autenticacion.

    @Test
    void debeRechazarSolicitudSinToken() throws Exception {

        mockMvc.perform(get("/api/kafka-admin/topics"))
                .andExpect(status().isUnauthorized());

        System.out.println(
                "[TEST OK] Solicitud sin token: 401");
    }

    // PRUEBA 2: Usuario sin permisos administrativos.

    @Test
    void debeRechazarUsuarioNoAdministrador() throws Exception {

        mockMvc.perform(
                get("/api/kafka-admin/topics")
                        .with(jwt()
                                .jwt(token -> token.claim(
                                        "oid", "cliente-prueba-local"))
                                .authorities(
                                        new SimpleGrantedAuthority(
                                                "SCOPE_Orders.Read")))
        )
        .andExpect(status().isForbidden());

        System.out.println(
                "[TEST OK] Usuario no autorizado: 403");
    }

    // PRUEBA 3: Administrador sin el scope requerido.

    @Test
    void debeRechazarAdministradorSinScope() throws Exception {

        mockMvc.perform(
                get("/api/kafka-admin/topics")
                        .with(jwt()
                                .jwt(token -> token.claim(
                                        "oid", "admin-prueba-local"))
                                .authorities(
                                        new SimpleGrantedAuthority(
                                                "SCOPE_OtroPermiso")))
        )
        .andExpect(status().isForbidden());

        System.out.println(
                "[TEST OK] Administrador sin scope: 403");
    }

    // PRUEBA 4: Administracion real de topicos Kafka.

    @Test
    void debeAdministrarTopicosKafka() throws Exception {

        String topico = "prueba-admin-"
                + UUID.randomUUID().toString().substring(0, 8);

        // 1. Listar topicos.

        mockMvc.perform(
                get("/api/kafka-admin/topics")
                        .with(administrador())
        )
        .andExpect(status().isOk());

        System.out.println(
                "[TEST OK] Listar topicos: 200");

        // 2. Crear topico con 3 particiones,
        // 3 replicas y 24 horas de retencion.

        String contenido = """
                {
                    "nombre": "%s",
                    "particiones": 3,
                    "replicacion": 3,
                    "retencionMs": 86400000
                }
                """.formatted(topico);

        mockMvc.perform(
                post("/api/kafka-admin/topics")
                        .with(administrador())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(contenido)
        )
        .andExpect(status().isCreated());

        System.out.println(
                "[TEST OK] Topico creado: " + topico);

        try {

            // Verificar configuracion inicial directamente en Kafka.

            verificarConfiguracion(topico, 3, 86400000L);

            // 3. Modificar retencion de 24 a 48 horas.

            actualizarConReintentos(
                    "/api/kafka-admin/topics/"
                            + topico + "/retencion",
                    """
                    {
                        "retencionMs": 172800000
                    }
                    """
            );

            System.out.println(
                    "[TEST OK] Retencion modificada");

            // 4. Aumentar particiones de 3 a 6.

            actualizarConReintentos(
                    "/api/kafka-admin/topics/"
                            + topico + "/particiones",
                    """
                    {
                        "particiones": 6
                    }
                    """
            );

            System.out.println(
                    "[TEST OK] Particiones aumentadas a 6");

            // Verificar configuracion final directamente en Kafka.

            verificarConfiguracion(topico, 6, 172800000L);

            // 5. Listar grupos de consumidores.

            mockMvc.perform(
                    get("/api/kafka-admin/consumer-groups")
                            .with(administrador())
            )
            .andExpect(status().isOk());

            System.out.println(
                    "[TEST OK] Consumer groups consultados");

        } finally {

            // 6. Eliminar solamente el topico de prueba.

            mockMvc.perform(
                    delete("/api/kafka-admin/topics/" + topico)
                            .with(administrador())
            )
            .andExpect(status().isOk());

            System.out.println(
                    "[TEST OK] Topico de prueba eliminado");
        }
    }
}
