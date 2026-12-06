package com.pedidos360.backend_pedidos360.config;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.stereotype.Component;

/**
 * Valida el token JWT de Azure (firma, emisor, audiencia y vencimiento) y entrega
 * quién es el usuario (oid) y su rol (Admin, Operador o Cliente).
 *
 * Se usa dentro de los controladores de pedidos y del inicio de pago. No toca el resto
 * de la seguridad (monitoreo, retorno de Transbank, catálogo), que sigue igual.
 *
 * Variables opcionales (las mismas del monitoreo):
 *   PEDIDOS360_ADMIN_OIDS  -> OIDs que siempre son admin (si no existe usa PEDIDOS360_MONITOR_ADMIN_OIDS)
 *   PEDIDOS360_MONITOR_ISSUER / _AUDIENCE / _JWKS
 */
@Component
public class UserAuth {

    private static final Logger log = LoggerFactory.getLogger(UserAuth.class);

    /** Usuario ya validado. */
    public record Usuario(String oid, Set<String> roles) {

        public boolean esAdmin() {
            return roles.contains("ADMIN");
        }

        public boolean esOperador() {
            return roles.contains("OPERADOR");
        }

        public boolean esCliente() {
            return roles.contains("CLIENTE");
        }

        /** Admin u operador: ven y gestionan todos los pedidos. */
        public boolean esStaff() {
            return esAdmin() || esOperador();
        }

        public boolean tieneRol() {
            return esAdmin() || esOperador() || esCliente();
        }
    }

    /** Resultado: o viene el usuario, o viene la respuesta de error (401/403) lista para devolver. */
    public record Resultado(Usuario usuario, ResponseEntity<Map<String, String>> error) {

        public boolean ok() {
            return error == null;
        }
    }

    private final NimbusJwtDecoder decoder;
    private final Set<String> adminOids;

    public UserAuth(
            @Value("${PEDIDOS360_ADMIN_OIDS:${PEDIDOS360_MONITOR_ADMIN_OIDS:}}") String adminOids,
            @Value("${PEDIDOS360_MONITOR_ISSUER:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/v2.0}") String issuer,
            @Value("${PEDIDOS360_MONITOR_AUDIENCE:a17cda30-9d3b-4af4-8bfe-75e8ad13aa24}") String audience,
            @Value("${PEDIDOS360_MONITOR_JWKS:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/discovery/v2.0/keys}") String jwks) {

        this.adminOids = Arrays.stream(adminOids.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());

        OAuth2TokenValidator<Jwt> validarAudiencia = jwt -> {
            List<String> aud = jwt.getAudience();
            boolean ok = aud != null && (aud.contains(audience) || aud.contains("api://" + audience));
            return ok
                    ? OAuth2TokenValidatorResult.success()
                    : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token", "Audiencia incorrecta", null));
        };

        this.decoder = NimbusJwtDecoder.withJwkSetUri(jwks).build();
        this.decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(issuer), validarAudiencia));
    }

    /** 401 si no hay token o es inválido; 403 si el usuario no tiene ningún rol de la app. */
    public Resultado autenticar(String authorization) {
        if (authorization == null || authorization.length() < 8
                || !authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return fallo(HttpStatus.UNAUTHORIZED, "Falta el token de autenticación.");
        }

        Jwt jwt;
        try {
            jwt = decoder.decode(authorization.substring(7).trim());
        } catch (Exception e) {
            log.warn("[UserAuth] Token rechazado: {}", e.getMessage());
            return fallo(HttpStatus.UNAUTHORIZED, "Token inválido o vencido.");
        }

        String oid = jwt.getClaimAsString("oid");
        if (oid == null || oid.isBlank()) {
            oid = jwt.getSubject();
        }
        if (oid == null || oid.isBlank()) {
            return fallo(HttpStatus.UNAUTHORIZED, "El token no identifica al usuario.");
        }

        Set<String> roles = new HashSet<>();
        List<String> delToken = jwt.getClaimAsStringList("roles");
        if (delToken != null) {
            for (String r : delToken) {
                String rol = r.trim().toUpperCase();
                roles.add("ADMINISTRADOR".equals(rol) ? "ADMIN" : rol);
            }
        }
        if (adminOids.contains(oid)) {
            roles.add("ADMIN");
        }

        Usuario usuario = new Usuario(oid, roles);
        if (!usuario.tieneRol()) {
            return fallo(HttpStatus.FORBIDDEN, "Tu usuario no tiene un rol asignado en la aplicación.");
        }
        return new Resultado(usuario, null);
    }

    public static ResponseEntity<Map<String, String>> prohibido(String mensaje) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of("error", mensaje));
    }

    private static Resultado fallo(HttpStatus status, String mensaje) {
        return new Resultado(null, ResponseEntity.status(status).body(Map.of("error", mensaje)));
    }
}
