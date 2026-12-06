package com.pedidos360.backend_pedidos360.controller;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.pedidos360.backend_pedidos360.config.UserAuth;
import com.pedidos360.backend_pedidos360.model.EventoPedido;
import com.pedidos360.backend_pedidos360.model.Order;
import com.pedidos360.backend_pedidos360.model.OrderOwner;
import com.pedidos360.backend_pedidos360.model.PaymentTransaction;
import com.pedidos360.backend_pedidos360.model.Product;
import com.pedidos360.backend_pedidos360.repository.OrderOwnerRepository;
import com.pedidos360.backend_pedidos360.repository.OrderRepository;
import com.pedidos360.backend_pedidos360.repository.PaymentTransactionRepository;
import com.pedidos360.backend_pedidos360.repository.ProductRepository;
import com.pedidos360.backend_pedidos360.service.KafkaProducerService;
import com.pedidos360.backend_pedidos360.service.OrderRules;

import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final OrderRepository orderRepository;
    private final ProductRepository productRepository;
    private final PaymentTransactionRepository paymentRepository;
    private final KafkaProducerService kafkaProducerService;
    private final OrderOwnerRepository ownerRepository;
    private final UserAuth userAuth;
    private final ObjectMapper objectMapper;

    public OrderController(
            OrderRepository orderRepository,
            ProductRepository productRepository,
            PaymentTransactionRepository paymentRepository,
            KafkaProducerService kafkaProducerService,
            OrderOwnerRepository ownerRepository,
            UserAuth userAuth,
            ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.productRepository = productRepository;
        this.paymentRepository = paymentRepository;
        this.kafkaProducerService = kafkaProducerService;
        this.ownerRepository = ownerRepository;
        this.userAuth = userAuth;
        this.objectMapper = objectMapper;
    }

    // ------------------------------------------------------------------
    // Consultar pedidos: el cliente solo ve los suyos; admin y operador ven todos
    // ------------------------------------------------------------------
    @GetMapping
    public ResponseEntity<?> getOrders(
            @RequestHeader(value = "Authorization", required = false) String authorization) {

        var auth = userAuth.autenticar(authorization);
        if (!auth.ok()) {
            return auth.error();
        }
        var usuario = auth.usuario();

        if (usuario.esStaff()) {
            return ResponseEntity.ok(orderRepository.findAll());
        }

        Set<Long> ids = ownerRepository.findByOwnerOid(usuario.oid()).stream()
                .map(OrderOwner::getOrderId)
                .collect(Collectors.toSet());
        return ResponseEntity.ok(orderRepository.findAllById(ids));
    }

    @PostMapping
    public ResponseEntity<?> createOrder(
            @RequestBody Order order,
            @RequestHeader(value = "Authorization", required = false) String authorization) {

        var auth = userAuth.autenticar(authorization);
        if (!auth.ok()) {
            return auth.error();
        }

        if (order == null) {
            return ResponseEntity.badRequest().body(
                Map.of("error", "No se recibieron datos del pedido.")
            );
        }

        if (order.getCliente() == null ||
            order.getCliente().isBlank()) {

            return ResponseEntity.badRequest().body(
                Map.of("error", "El nombre de la empresa es obligatorio.")
            );
        }

        if (order.getTotal() == null ||
            !Double.isFinite(order.getTotal()) ||
            order.getTotal() <= 0) {

            return ResponseEntity.badRequest().body(
                Map.of("error", "El total del pedido no es válido.")
            );
        }

        order.setId(null);
        order.setEstado("CREADO");
        order.setFecha(LocalDate.now().toString());

        if ((order.getDetalleProductos() == null || order.getDetalleProductos().isBlank())
                && order.getProductoNombre() != null && !order.getProductoNombre().isBlank()) {
            int qty = (order.getCantidad() != null && order.getCantidad() > 0) ? order.getCantidad() : 1;
            order.setDetalleProductos(order.getProductoNombre().trim() + " (x" + qty + ")");
        }

        Order nuevoPedido = orderRepository.save(order);

        // El dueño sale del token, no de lo que mande Angular
        ownerRepository.save(new OrderOwner(nuevoPedido.getId(), auth.usuario().oid()));

        System.out.println(
            "[Pedidos360] Pedido creado #" + nuevoPedido.getId()
        );

        return ResponseEntity.status(HttpStatus.CREATED)
            .body(nuevoPedido);
    }

    // ------------------------------------------------------------------
    // Editar pedido (admin)
    // ------------------------------------------------------------------
    @PutMapping("/{id}")
    public ResponseEntity<?> updateOrder(
            @PathVariable Long id,
            @RequestBody Order datos,
            @RequestHeader(value = "Authorization", required = false) String authorization) {

        var auth = userAuth.autenticar(authorization);
        if (!auth.ok()) {
            return auth.error();
        }
        if (!auth.usuario().esAdmin()) {
            return UserAuth.prohibido("Solo un administrador puede editar pedidos.");
        }

        Order pedido = orderRepository.findById(id).orElse(null);
        if (pedido == null) {
            return error(HttpStatus.NOT_FOUND, "Pedido no encontrado.");
        }

        String actual = OrderRules.normalizar(pedido.getEstado());
        if (!OrderRules.esEditable(actual)) {
            return error(HttpStatus.CONFLICT, "Un pedido ENTREGADO o CANCELADO no se puede modificar.");
        }
        if (pagoEnCurso(id)) {
            return error(HttpStatus.CONFLICT, "El pedido tiene un pago en curso, no se puede modificar ahora.");
        }

        // Nombre de la empresa
        String cliente = null;
        if (datos.getCliente() != null) {
            cliente = datos.getCliente().trim();
            if (cliente.isEmpty()) {
                return error(HttpStatus.BAD_REQUEST, "El nombre de la empresa es obligatorio.");
            }
        }

        // Producto / cantidad: el monto se calcula aquí con los precios de la base de datos
        // (el total que manda Angular no se usa).
        Long productoId = datos.getProductoId() != null ? datos.getProductoId() : pedido.getProductoId();
        Integer cantidad = datos.getCantidad() != null ? datos.getCantidad() : pedido.getCantidad();
        boolean cambiaProductos = productoId != null
                && (!productoId.equals(pedido.getProductoId()) || !Objects.equals(cantidad, pedido.getCantidad()));

        Product producto = null;
        if (cambiaProductos) {
            if (!OrderRules.permiteCambiarProductos(actual) || estaPagado(id, actual)) {
                return error(HttpStatus.CONFLICT,
                        "Los productos solo se pueden cambiar mientras el pedido no esté pagado.");
            }
            if (cantidad == null || cantidad <= 0) {
                return error(HttpStatus.BAD_REQUEST, "La cantidad no es válida.");
            }
            producto = productRepository.findById(productoId).orElse(null);
            if (producto == null) {
                return error(HttpStatus.BAD_REQUEST, "Producto no encontrado.");
            }
            if (producto.getPrecio() == null || producto.getPrecio() <= 0) {
                return error(HttpStatus.BAD_REQUEST, "El producto no tiene un precio válido.");
            }
            if (producto.getStock() == null || producto.getStock() < cantidad) {
                return error(HttpStatus.CONFLICT, "Stock insuficiente para " + producto.getNombre());
            }
        }

        // Todo validado: ahora sí se modifica
        if (cliente != null) {
            pedido.setCliente(cliente);
        }
        if (producto != null) {
            BigDecimal total = BigDecimal.valueOf(producto.getPrecio())
                    .multiply(BigDecimal.valueOf(cantidad));
            pedido.setProductoId(producto.getId());
            pedido.setProductoNombre(producto.getNombre());
            pedido.setCantidad(cantidad);
            pedido.setTotal(total.doubleValue());
            pedido.setDetalleProductos(producto.getNombre() + " (x" + cantidad + ")");
        }

        return ResponseEntity.ok(orderRepository.save(pedido));
    }

    // ------------------------------------------------------------------
    // Cambiar estado (admin)
    // ------------------------------------------------------------------
    @PutMapping("/{id}/status")
    public ResponseEntity<?> updateStatus(
            @PathVariable Long id,
            @RequestBody(required = false) String body,
            @RequestParam(value = "estado", required = false) String estadoParam,
            @RequestParam(value = "status", required = false) String statusParam,
            @RequestHeader(value = "Authorization", required = false) String authorization) {

        var auth = userAuth.autenticar(authorization);
        if (!auth.ok()) {
            return auth.error();
        }
        if (!auth.usuario().esStaff()) {
            return UserAuth.prohibido("Solo administradores u operadores pueden cambiar el estado.");
        }

        Order pedido = orderRepository.findById(id).orElse(null);
        if (pedido == null) {
            return error(HttpStatus.NOT_FOUND, "Pedido no encontrado.");
        }

        String nuevo = OrderRules.normalizar(extraerEstado(body, estadoParam, statusParam));
        if (nuevo == null) {
            return error(HttpStatus.BAD_REQUEST,
                    "Estado no válido. Los estados son: CREADO, ACEPTADO, PAGADO, EN_PREPARACIÓN, "
                    + "DESPACHADO, ENTREGADO y CANCELADO.");
        }

        // Igual que en el front: aceptar y cancelar son solo del administrador
        if ((OrderRules.ACEPTADO.equals(nuevo) || OrderRules.CANCELADO.equals(nuevo))
                && !auth.usuario().esAdmin()) {
            return UserAuth.prohibido("Solo un administrador puede aceptar o cancelar pedidos.");
        }

        String actual = OrderRules.normalizar(pedido.getEstado());
        if (nuevo.equals(actual)) {
            return ResponseEntity.ok(pedido);
        }

        String problema = OrderRules.validarTransicion(
                actual, nuevo, estaPagado(id, actual), pagoEnCurso(id));
        if (problema != null) {
            return error(HttpStatus.CONFLICT, problema);
        }

        pedido.setEstado(nuevo);
        Order guardado = orderRepository.save(pedido);
        publicarEvento(guardado);

        return ResponseEntity.ok(guardado);
    }

    // ------------------------------------------------------------------
    // Eliminar pedido (admin)
    // ------------------------------------------------------------------
    @Transactional
    @DeleteMapping("/{id}")
    public ResponseEntity<?> deleteOrder(
            @PathVariable Long id,
            @RequestHeader(value = "Authorization", required = false) String authorization) {

        var auth = userAuth.autenticar(authorization);
        if (!auth.ok()) {
            return auth.error();
        }
        if (!auth.usuario().esAdmin()) {
            return UserAuth.prohibido("Solo un administrador puede eliminar pedidos.");
        }

        Order pedido = orderRepository.findById(id).orElse(null);
        if (pedido == null) {
            return error(HttpStatus.NOT_FOUND, "Pedido no encontrado.");
        }

        String actual = OrderRules.normalizar(pedido.getEstado());
        if (!OrderRules.permiteEliminar(actual)
                || estaPagado(id, actual)
                || pagoEnCurso(id)) {
            return error(HttpStatus.CONFLICT,
                    "Solo se pueden eliminar pedidos sin pago (CREADO, ACEPTADO o CANCELADO).");
        }

        orderRepository.deleteById(id);
        ownerRepository.deleteById(id);
        return ResponseEntity.ok(Map.of("mensaje", "Pedido eliminado."));
    }

    // ------------------------------------------------------------------
    // Auxiliares
    // ------------------------------------------------------------------

    private static ResponseEntity<Map<String, String>> error(HttpStatus status, String mensaje) {
        return ResponseEntity.status(status).body(Map.of("error", mensaje));
    }

    /**
     * Angular puede mandar el estado como {"estado":"ACEPTADO"}, como texto simple
     * o como parámetro en la URL (?estado=ACEPTADO). Se aceptan todas las formas.
     */
    private String extraerEstado(String body, String estadoParam, String statusParam) {
        if (estadoParam != null && !estadoParam.isBlank()) {
            return estadoParam;
        }
        if (statusParam != null && !statusParam.isBlank()) {
            return statusParam;
        }
        if (body == null || body.isBlank()) {
            return null;
        }

        String texto = body.trim();
        if (texto.startsWith("{")) {
            try {
                Map<?, ?> json = objectMapper.readValue(texto, Map.class);
                for (String clave : List.of("estado", "status", "nuevoEstado", "newStatus", "state")) {
                    Object valor = json.get(clave);
                    if (valor != null) {
                        return valor.toString();
                    }
                }
            } catch (Exception e) {
                log.warn("[Pedidos360] No se pudo leer el cuerpo del cambio de estado: {}", e.getMessage());
            }
            return null;
        }

        if (texto.length() >= 2 && texto.startsWith("\"") && texto.endsWith("\"")) {
            texto = texto.substring(1, texto.length() - 1);
        }
        return texto;
    }

    /** Pagado: estado que ya implica pago, o transacción Webpay procesada. */
    private boolean estaPagado(Long orderId, String estado) {
        if (OrderRules.implicaPago(estado)) {
            return true;
        }
        return paymentRepository.findByOrderId(orderId).stream()
                .anyMatch(p -> "PROCESSED".equals(p.getEstado()));
    }

    /** Pago en curso: autorizado y sin procesar, o Webpay iniciado hace menos de 15 minutos. */
    private boolean pagoEnCurso(Long orderId) {
        Instant limite = Instant.now().minus(Duration.ofMinutes(15));
        for (PaymentTransaction p : paymentRepository.findByOrderId(orderId)) {
            if ("AUTHORIZED".equals(p.getEstado())) {
                return true;
            }
            if ("CREATED".equals(p.getEstado())
                    && p.getCreatedAt() != null
                    && p.getCreatedAt().isAfter(limite)) {
                return true;
            }
        }
        return false;
    }

    /** Aviso del cambio de estado a Kafka; en segundo plano para no retrasar la respuesta. */
    private void publicarEvento(Order pedido) {
        CompletableFuture.runAsync(() -> {
            try {
                String id = String.valueOf(pedido.getId());
                kafkaProducerService.enviarEvento(id,
                        new EventoPedido(id, pedido.getEstado(), pedido.getTotal()));
            } catch (Exception e) {
                log.warn("[Pedidos360] No se pudo publicar en Kafka el pedido #{}: {}",
                        pedido.getId(), e.getMessage());
            }
        });
    }
}
