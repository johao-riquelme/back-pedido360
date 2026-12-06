package com.pedidos360.backend_pedidos360.service;

import java.text.Normalizer;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Reglas de estados de los pedidos (sin dependencias de Spring).
 *
 * Flujo con Webpay:  CREADO -> (pago Webpay) PAGADO -> EN_PREPARACIÓN -> DESPACHADO -> ENTREGADO
 * (el admin "acepta" el pedido ya pagado, que en el front es el paso PAGADO -> EN_PREPARACIÓN).
 * Pedido manual del admin: CREADO -> ACEPTADO -> EN_PREPARACIÓN -> DESPACHADO -> ENTREGADO
 * CANCELADO solo si todavía no hay pago confirmado ni en proceso.
 * PAGADO nunca se asigna a mano: lo hace el flujo de Transbank (Receiver).
 */
public final class OrderRules {

    public static final String CREADO = "CREADO";
    public static final String ACEPTADO = "ACEPTADO";
    public static final String PAGADO = "PAGADO";
    public static final String EN_PREPARACION = "EN_PREPARACIÓN";
    public static final String DESPACHADO = "DESPACHADO";
    public static final String ENTREGADO = "ENTREGADO";
    public static final String CANCELADO = "CANCELADO";

    // Desde qué estado se puede pasar a cuáles
    private static final Map<String, Set<String>> SIGUIENTES = Map.of(
            CREADO, Set.of(ACEPTADO, CANCELADO),
            ACEPTADO, Set.of(EN_PREPARACION, CANCELADO),
            PAGADO, Set.of(ACEPTADO, EN_PREPARACION),
            EN_PREPARACION, Set.of(DESPACHADO),
            DESPACHADO, Set.of(ENTREGADO));

    private OrderRules() {
    }

    /** Devuelve el estado "oficial" o null si no se reconoce (acepta con/sin tilde y minúsculas). */
    public static String normalizar(String estado) {
        if (estado == null) {
            return null;
        }
        String n = Normalizer.normalize(estado.trim(), Normalizer.Form.NFD)
                .replaceAll("\\p{M}", "")
                .toUpperCase(Locale.ROOT)
                .replace(' ', '_');
        return switch (n) {
            case "CREADO", "PENDIENTE" -> CREADO;      // "Pendiente" viene de los datos de ejemplo
            case "ACEPTADO" -> ACEPTADO;
            case "PAGADO" -> PAGADO;
            case "EN_PREPARACION" -> EN_PREPARACION;
            case "DESPACHADO", "ENVIADO" -> DESPACHADO; // "Enviado" viene de los datos de ejemplo
            case "ENTREGADO" -> ENTREGADO;
            case "CANCELADO" -> CANCELADO;
            default -> null;
        };
    }

    /** Estados que ya suponen que el pedido fue pagado. */
    public static boolean implicaPago(String estado) {
        return PAGADO.equals(estado) || EN_PREPARACION.equals(estado)
                || DESPACHADO.equals(estado) || ENTREGADO.equals(estado);
    }

    /** null si la transición es válida; si no, el mensaje de error. */
    public static String validarTransicion(String actual, String nuevo, boolean pagado, boolean pagoEnCurso) {
        if (actual == null) {
            return "El estado actual del pedido no es válido.";
        }
        if (PAGADO.equals(nuevo)) {
            return "El estado PAGADO solo lo confirma el pago con Webpay.";
        }
        if (!SIGUIENTES.getOrDefault(actual, Set.of()).contains(nuevo)) {
            return "No se puede pasar de " + actual + " a " + nuevo + ".";
        }
        if (CANCELADO.equals(nuevo) && (pagado || pagoEnCurso)) {
            return "No se puede cancelar un pedido con pago confirmado o en proceso.";
        }
        return null;
    }

    /** ENTREGADO y CANCELADO ya no se editan. */
    public static boolean esEditable(String actual) {
        return actual != null && !ENTREGADO.equals(actual) && !CANCELADO.equals(actual);
    }

    /**
     * Productos y monto solo se tocan en CREADO (igual que el front). Un pedido ACEPTADO ya
     * tiene el stock descontado, así que cambiarlo dejaría el inventario mal.
     */
    public static boolean permiteCambiarProductos(String actual) {
        return CREADO.equals(actual);
    }

    /** Solo se borran pedidos sin pago. */
    public static boolean permiteEliminar(String actual) {
        return CREADO.equals(actual) || ACEPTADO.equals(actual) || CANCELADO.equals(actual);
    }
}
