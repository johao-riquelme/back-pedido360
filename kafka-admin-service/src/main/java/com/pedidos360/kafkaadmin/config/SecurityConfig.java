package com.pedidos360.kafkaadmin.config;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.*;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableWebSecurity
public class SecurityConfig {

    @Bean
    public SecurityFilterChain filterChain(
            HttpSecurity http,

            @Value("${PEDIDOS360_KAFKA_ADMIN_OIDS:${PEDIDOS360_MONITOR_ADMIN_OIDS:}}")
            String adminOids,

            @Value("${PEDIDOS360_MONITOR_ISSUER:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/v2.0}")
            String issuer,

            @Value("${PEDIDOS360_MONITOR_AUDIENCE:a17cda30-9d3b-4af4-8bfe-75e8ad13aa24}")
            String audience,

            @Value("${PEDIDOS360_MONITOR_JWKS:https://login.microsoftonline.com/fd7c1051-f107-4307-a49d-b7901ba3e873/discovery/v2.0/keys}")
            String jwks,

            @Value("${KAFKA_ADMIN_REQUIRED_SCOPE:Orders.Read}")
            String requiredScope

    ) throws Exception {

        // Usuarios autorizados para administrar Kafka

        Set<String> admins = Arrays.stream(adminOids.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toSet());

        // Validacion de la firma del JWT

        NimbusJwtDecoder decoder =
                NimbusJwtDecoder.withJwkSetUri(jwks).build();

        // Validacion de la audiencia del token

        OAuth2TokenValidator<Jwt> audienceValidator = jwt ->

                jwt.getAudience() != null
                        && jwt.getAudience().contains(audience)

                        ? OAuth2TokenValidatorResult.success()

                        : OAuth2TokenValidatorResult.failure(
                                new OAuth2Error(
                                        "invalid_token",
                                        "Audiencia incorrecta",
                                        null
                                )
                        );

        // Validacion del emisor, vigencia y audiencia

        decoder.setJwtValidator(
                new DelegatingOAuth2TokenValidator<>(
                        JwtValidators.createDefaultWithIssuer(issuer),
                        audienceValidator
                )
        );

        http

            // API REST sin autenticacion mediante cookies

            .csrf(csrf -> csrf.disable())

            // No almacenar sesiones en el servidor

            .sessionManagement(session ->
                    session.sessionCreationPolicy(
                            SessionCreationPolicy.STATELESS
                    )
            )

            // Autorizar solamente administradores

            .authorizeHttpRequests(auth -> auth

                    .requestMatchers("/api/kafka-admin/**")
                    .access((authentication, context) -> {

                        var principal = authentication.get();

                        boolean autorizado =
                                principal instanceof JwtAuthenticationToken jwt

                                && principal.isAuthenticated()

                                && jwt.getToken()
                                      .getClaimAsString("oid") != null

                                && admins.contains(
                                        jwt.getToken()
                                           .getClaimAsString("oid")
                                )

                                && jwt.getAuthorities().stream()
                                      .anyMatch(authority ->
                                              authority.getAuthority()
                                                      .equals(
                                                          "SCOPE_" + requiredScope
                                                      )
                                      );

                        return new AuthorizationDecision(autorizado);
                    })

                    .anyRequest().denyAll()
            )

            // Autenticacion mediante JWT de Azure AD

            .oauth2ResourceServer(oauth2 ->
                    oauth2.jwt(jwt -> jwt.decoder(decoder))
            );

        return http.build();
    }
}