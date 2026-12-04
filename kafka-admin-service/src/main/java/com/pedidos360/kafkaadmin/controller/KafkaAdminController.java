package com.pedidos360.kafkaadmin.controller;

import com.pedidos360.kafkaadmin.service.KafkaAdminService;

import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/api/kafka-admin")
public class KafkaAdminController {

    private static final Logger log =
            LoggerFactory.getLogger(KafkaAdminController.class);

    private final KafkaAdminService kafkaAdminService;

    @Value("${pedidos360.kafka.topic.partitions:3}")
    private int particionesPredeterminadas;

    @Value("${pedidos360.kafka.topic.replicas:1}")
    private short replicacionPredeterminada;

    public KafkaAdminController(
            KafkaAdminService kafkaAdminService) {

        this.kafkaAdminService = kafkaAdminService;
    }

    // Listar topicos

    @GetMapping("/topics")
    public ResponseEntity<?> listarTopicos()
            throws ExecutionException, InterruptedException {

        return ResponseEntity.ok(
                kafkaAdminService.listarTopicos()
        );
    }

    // Crear topicos

    @PostMapping("/topics")
    public ResponseEntity<?> crearTopico(
            @RequestBody CrearTopicoRequest body)
            throws ExecutionException, InterruptedException {

        String nombre = body.nombre();

        int particiones = body.particiones() == null
                ? particionesPredeterminadas
                : body.particiones();

        short replicacion = body.replicacion() == null
                ? replicacionPredeterminada
                : body.replicacion();

        long retencionMs = body.retencionMs() == null
                ? 604800000L
                : body.retencionMs();

        String mensaje = kafkaAdminService.crearTopico(
                nombre,
                particiones,
                replicacion,
                retencionMs
        );

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(Map.of("mensaje", mensaje));
    }

    // Modificar retencion

    @PutMapping("/topics/{nombre}/retencion")
    public ResponseEntity<?> actualizarRetencion(
            @PathVariable("nombre") String nombre,
            @RequestBody RetencionRequest body)
            throws ExecutionException, InterruptedException {

        if (body.retencionMs() == null) {
            throw new IllegalArgumentException(
                    "Debe indicar retencionMs."
            );
        }

        String mensaje =
                kafkaAdminService.modificarRetencionTopico(
                        nombre,
                        body.retencionMs()
                );

        return ResponseEntity.ok(
                Map.of("mensaje", mensaje)
        );
    }

    // Aumentar particiones

    @PutMapping("/topics/{nombre}/particiones")
    public ResponseEntity<?> aumentarParticiones(
            @PathVariable("nombre") String nombre,
            @RequestBody ParticionesRequest body)
            throws ExecutionException, InterruptedException {

        if (body.particiones() == null) {
            throw new IllegalArgumentException(
                    "Debe indicar la cantidad de particiones."
            );
        }

        String mensaje =
                kafkaAdminService.aumentarParticiones(
                        nombre,
                        body.particiones()
                );

        return ResponseEntity.ok(
                Map.of("mensaje", mensaje)
        );
    }

    // Eliminar topicos

    @DeleteMapping("/topics/{nombre}")
    public ResponseEntity<?> eliminarTopico(
            @PathVariable("nombre") String nombre)
            throws ExecutionException, InterruptedException {

        String mensaje =
                kafkaAdminService.eliminarTopico(nombre);

        return ResponseEntity.ok(
                Map.of("mensaje", mensaje)
        );
    }

    // Listar grupos de consumidores

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listarConsumerGroups()
            throws ExecutionException, InterruptedException {

        return ResponseEntity.ok(
                kafkaAdminService.listarConsumerGroups()
        );
    }

    // Manejo de parametros invalidos

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<?> manejarParametrosInvalidos(
            IllegalArgumentException ex) {

        return ResponseEntity.badRequest().body(
                Map.of("error", ex.getMessage())
        );
    }

    // Manejo de errores de Kafka

    @ExceptionHandler(ExecutionException.class)
    public ResponseEntity<?> manejarErrorKafka(
            ExecutionException ex) {

        Throwable causa = ex.getCause();

        if (causa instanceof TopicExistsException) {

            return ResponseEntity
                    .status(HttpStatus.CONFLICT)
                    .body(Map.of(
                            "error", "El topico ya existe."
                    ));
        }

        if (causa instanceof UnknownTopicOrPartitionException) {

            return ResponseEntity
                    .status(HttpStatus.NOT_FOUND)
                    .body(Map.of(
                            "error", "El topico no existe."
                    ));
        }

        log.error("Error en operacion administrativa Kafka", ex);

        return ResponseEntity
                .status(HttpStatus.BAD_GATEWAY)
                .body(Map.of(
                        "error",
                        "No fue posible completar la operacion en Kafka."
                ));
    }

    // Manejo de operaciones interrumpidas

    @ExceptionHandler(InterruptedException.class)
    public ResponseEntity<?> manejarInterrupcion(
            InterruptedException ex) {

        Thread.currentThread().interrupt();

        log.warn("Operacion administrativa interrumpida", ex);

        return ResponseEntity
                .status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of(
                        "error", "Operacion interrumpida."
                ));
    }

    // Estructuras para recibir solicitudes JSON

    public record CrearTopicoRequest(
            String nombre,
            Integer particiones,
            Short replicacion,
            Long retencionMs) {
    }

    public record RetencionRequest(
            Long retencionMs) {
    }

    public record ParticionesRequest(
            Integer particiones) {
    }
}