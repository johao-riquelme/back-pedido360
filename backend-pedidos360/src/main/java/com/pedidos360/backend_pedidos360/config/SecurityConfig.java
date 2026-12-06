package com.pedidos360.backend_pedidos360.config;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;

/**
 * Seguridad general del backend: Resource Server con JWT de Azure AD.
 * (El monitoreo /api/monitoreo/** tiene su propia cadena en MonitoreoSecurityConfig.)
 *
 * - Sin token válido -> 401. Con token pero sin permiso -> 403.
 * - Públicos: catálogo (GET /api/products) y el retorno de Transbank (/api/payments/commit),
 *   que no trae token porque lo valida el propio flujo de Transbank.
 * - Pedidos e inicio de pago: hay que estar autenticado (los roles y el dueño se revisan en el controlador).
 * - Crear/editar/eliminar productos y /api/messages: solo Admin.
 * - La consola H2 queda bloqueada.
 */
@Configuration
@EnableWebSecurity
public class SecurityConfig {

    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http, JwtAuthenticationConverter jwtConverter) throws Exception {
        http
            .cors(cors -> cors.configurationSource(corsConfigurationSource()))
            .csrf(csrf -> csrf.disable())
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(auth -> auth
                .requestMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                .requestMatchers("/error").permitAll()
                // Retorno de Transbank (el navegador vuelve sin token)
                .requestMatchers("/api/payments/commit").permitAll()
                // Catálogo: lo ve cualquiera
                .requestMatchers(HttpMethod.GET, "/api/products", "/api/products/**").permitAll()
                // Administración de productos y mensajería de prueba: solo Admin
                .requestMatchers(HttpMethod.POST, "/api/products", "/api/products/**").hasRole("ADMIN")
                .requestMatchers(HttpMethod.PUT, "/api/products/**").hasRole("ADMIN")
                .requestMatchers(HttpMethod.DELETE, "/api/products/**").hasRole("ADMIN")
                .requestMatchers("/api/messages/**").hasRole("ADMIN")
                // Pedidos e inicio de pago: con sesión (el detalle de permisos va en el controlador)
                .requestMatchers("/api/orders", "/api/orders/**").authenticated()
                .requestMatchers("/api/payments/**").authenticated()
                // Consola H2 y todo lo demás: bloqueado
                .anyRequest().denyAll()
            )
            .oauth2ResourceServer(o -> o.jwt(j -> j.jwtAuthenticationConverter(jwtConverter)));

        return http.build();
    }

    /** Valida firma (claves públicas de Azure), emisor, vencimiento y audiencia. */
    @Bean
    public JwtDecoder jwtDecoder(
            @Value("${PEDIDOS360_MONITOR_ISSUER:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/v2.0}") String issuer,
            @Value("${PEDIDOS360_MONITOR_AUDIENCE:a17cda30-9d3b-4af4-8bfe-75e8ad13aa24}") String audience,
            @Value("${PEDIDOS360_MONITOR_JWKS:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/discovery/v2.0/keys}") String jwks) {

        OAuth2TokenValidator<Jwt> validarAudiencia = jwt -> {
            List<String> aud = jwt.getAudience();
            boolean ok = aud != null && (aud.contains(audience) || aud.contains("api://" + audience));
            return ok
                    ? OAuth2TokenValidatorResult.success()
                    : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token", "Audiencia incorrecta", null));
        };

        NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(jwks).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
                JwtValidators.createDefaultWithIssuer(issuer), validarAudiencia));
        return decoder;
    }

    /** Convierte el claim "roles" de Azure (Admin, Operador, Cliente) en ROLE_ADMIN, ROLE_OPERADOR, ROLE_CLIENTE. */
    @Bean
    public JwtAuthenticationConverter jwtAuthenticationConverter(
            @Value("${PEDIDOS360_ADMIN_OIDS:${PEDIDOS360_MONITOR_ADMIN_OIDS:}}") String adminOids) {

        Set<String> admins = Arrays.stream(adminOids.split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
        JwtGrantedAuthoritiesConverter scopes = new JwtGrantedAuthoritiesConverter();

        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(jwt -> {
            Set<GrantedAuthority> authorities = new HashSet<>();
            Collection<GrantedAuthority> deScopes = scopes.convert(jwt);
            if (deScopes != null) {
                authorities.addAll(deScopes);
            }
            List<String> roles = jwt.getClaimAsStringList("roles");
            if (roles != null) {
                for (String r : roles) {
                    String rol = r.trim().toUpperCase();
                    if ("ADMINISTRADOR".equals(rol)) {
                        rol = "ADMIN";
                    }
                    authorities.add(new SimpleGrantedAuthority("ROLE_" + rol));
                }
            }
            if (admins.contains(jwt.getClaimAsString("oid"))) {
                authorities.add(new SimpleGrantedAuthority("ROLE_ADMIN"));
            }
            return authorities;
        });
        return converter;
    }

    /** CORS solo para el front (IP/dominio actual y localhost para desarrollo). */
    @Bean
    public CorsConfigurationSource corsConfigurationSource() {
        CorsConfiguration configuration = new CorsConfiguration();
        configuration.setAllowedOrigins(
                Arrays.stream(origenesPermitidos.split(",")).map(String::trim).filter(o -> !o.isEmpty()).toList());
        configuration.setAllowedMethods(List.of("GET", "POST", "PUT", "DELETE", "OPTIONS"));
        configuration.setAllowedHeaders(List.of("Authorization", "Content-Type", "Accept"));

        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", configuration);
        return source;
    }

    @Value("${pedidos360.cors.allowed-origins:${pedidos360.frontend-url:https://3.80.88.241.sslip.io},http://localhost:4200}")
    private String origenesPermitidos;
}
