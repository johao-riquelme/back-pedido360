package com.pedidos360.kafkaadmin;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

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

    @Test
    void debeRechazarSolicitudSinToken() throws Exception {

        mockMvc.perform(get("/api/kafka-admin/topics"))
                .andExpect(status().isUnauthorized());

        System.out.println(
                "[TEST OK] Solicitud sin token: 401");
    }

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

    @Test
    void debeAdministrarTopicosKafka() throws Exception {

        String topico = "prueba-admin-"
                + UUID.randomUUID().toString().substring(0, 8);

        // 1. Listar topicos

        mockMvc.perform(
                get("/api/kafka-admin/topics")
                        .with(administrador())
        )
        .andExpect(status().isOk());

        System.out.println(
                "[TEST OK] Listar topicos: 200");

        // 2. Crear topico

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

            // 3. Modificar retencion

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

            // 4. Aumentar particiones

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

            // 5. Listar grupos de consumidores

            mockMvc.perform(
                    get("/api/kafka-admin/consumer-groups")
                            .with(administrador())
            )
            .andExpect(status().isOk());

            System.out.println(
                    "[TEST OK] Consumer groups consultados");

        } finally {

            // 6. Eliminar solamente el topico de prueba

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