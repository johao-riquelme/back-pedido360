package com.pedidos360.kafkaadmin.service;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Service
public class KafkaAdminService {

    private final String bootstrapServers;

    public KafkaAdminService(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
            String bootstrapServers) {

        this.bootstrapServers = bootstrapServers;
    }

    // Conexion con Kafka

    private AdminClient crearCliente() {

        Map<String, Object> config = new HashMap<>();

        config.put(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers
        );

        config.put(
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                10000
        );

        config.put(
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                15000
        );

        return AdminClient.create(config);
    }

    // Listar topicos existentes

    public Set<String> listarTopicos()
            throws ExecutionException, InterruptedException {

        try (AdminClient client = crearCliente()) {

            return client.listTopics().names().get();
        }
    }

    // Crear un nuevo topico

    public String crearTopico(
            String nombre,
            int particiones,
            short replicacion,
            long retencionMs)
            throws ExecutionException, InterruptedException {

        validarNombre(nombre);
        validarRetencion(retencionMs);

        if (particiones < 1) {
            throw new IllegalArgumentException(
                    "Debe existir al menos una particion."
            );
        }

        if (replicacion < 1) {
            throw new IllegalArgumentException(
                    "La replicacion debe ser mayor o igual a 1."
            );
        }

        try (AdminClient client = crearCliente()) {

            int brokersDisponibles =
                    client.describeCluster().nodes().get().size();

            if (replicacion > brokersDisponibles) {
                throw new IllegalArgumentException(
                        "La replicacion supera la cantidad de brokers disponibles."
                );
            }

            Map<String, String> configs = new HashMap<>();

            configs.put(
                    TopicConfig.RETENTION_MS_CONFIG,
                    String.valueOf(retencionMs)
            );

            NewTopic nuevoTopico = new NewTopic(
                    nombre,
                    particiones,
                    replicacion
            ).configs(configs);

            client.createTopics(
                    Collections.singletonList(nuevoTopico)
            ).all().get();

            return "Topico '" + nombre + "' creado correctamente.";
        }
    }

    // Modificar la retencion de mensajes

    public String modificarRetencionTopico(
            String nombre,
            long retencionMs)
            throws ExecutionException, InterruptedException {

        validarNombre(nombre);
        validarRetencion(retencionMs);

        try (AdminClient client = crearCliente()) {

            ConfigResource resource = new ConfigResource(
                    ConfigResource.Type.TOPIC,
                    nombre
            );

            ConfigEntry entry = new ConfigEntry(
                    TopicConfig.RETENTION_MS_CONFIG,
                    String.valueOf(retencionMs)
            );

            Map<ConfigResource, Collection<AlterConfigOp>> cambios =
                    Collections.singletonMap(
                            resource,
                            Collections.singletonList(
                                    new AlterConfigOp(
                                            entry,
                                            AlterConfigOp.OpType.SET
                                    )
                            )
                    );

            client.incrementalAlterConfigs(cambios).all().get();

            return "Retencion del topico '" + nombre
                    + "' actualizada a " + retencionMs + " ms.";
        }
    }

    // Aumentar la cantidad de particiones

    public String aumentarParticiones(
            String nombre,
            int nuevasParticiones)
            throws ExecutionException, InterruptedException {

        validarNombre(nombre);

        try (AdminClient client = crearCliente()) {

            TopicDescription descripcion = client.describeTopics(
                    Collections.singletonList(nombre)
            ).allTopicNames().get().get(nombre);

            int particionesActuales =
                    descripcion.partitions().size();

            if (nuevasParticiones <= particionesActuales) {

                throw new IllegalArgumentException(
                        "La nueva cantidad debe ser mayor a "
                                + particionesActuales
                );
            }

            client.createPartitions(
                    Collections.singletonMap(
                            nombre,
                            NewPartitions.increaseTo(nuevasParticiones)
                    )
            ).all().get();

            return "Topico '" + nombre + "' actualizado a "
                    + nuevasParticiones + " particiones.";
        }
    }

    // Eliminar un topico

    public String eliminarTopico(String nombre)
            throws ExecutionException, InterruptedException {

        validarNombre(nombre);

        if ("pedidos-eventos".equals(nombre)
                || "pagos-eventos".equals(nombre)) {

            throw new IllegalArgumentException(
                    "No se permite eliminar topicos de negocio."
            );
        }

        try (AdminClient client = crearCliente()) {

            client.deleteTopics(
                    Collections.singletonList(nombre)
            ).all().get();

            return "Topico '" + nombre + "' eliminado correctamente.";
        }
    }

    // Listar grupos de consumidores

    public List<Map<String, Object>> listarConsumerGroups()
            throws ExecutionException, InterruptedException {

        try (AdminClient client = crearCliente()) {

            Collection<ConsumerGroupListing> groups =
                    client.listConsumerGroups().all().get();

            return groups.stream().map(group -> {

                Map<String, Object> info = new LinkedHashMap<>();

                info.put("groupId", group.groupId());

                info.put(
                        "isSimple",
                        group.isSimpleConsumerGroup()
                );

                info.put(
                        "state",
                        group.state()
                                .map(Enum::name)
                                .orElse("UNKNOWN")
                );

                return info;

            }).collect(Collectors.toList());
        }
    }

    // Validacion de nombres

    private void validarNombre(String nombre) {

        if (nombre == null
                || nombre.isBlank()
                || nombre.length() > 249
                || !nombre.matches("[a-zA-Z0-9._-]+")
                || nombre.equals(".")
                || nombre.equals("..")
                || nombre.startsWith("__")) {

            throw new IllegalArgumentException(
                    "El nombre del topico no es valido o esta reservado."
            );
        }
    }

    // Validacion de retencion

    private void validarRetencion(long retencionMs) {

        if (retencionMs < 1) {

            throw new IllegalArgumentException(
                    "La retencion debe ser mayor a 0 milisegundos."
            );
        }
    }
}