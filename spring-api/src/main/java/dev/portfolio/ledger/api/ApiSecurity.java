package dev.portfolio.ledger.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.core.DefaultOAuth2AuthenticatedPrincipal;
import org.springframework.security.oauth2.server.resource.introspection.BadOpaqueTokenException;
import org.springframework.security.oauth2.server.resource.introspection.OpaqueTokenIntrospector;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableMethodSecurity
public class ApiSecurity {
    @Bean
    SecurityFilterChain api(HttpSecurity http, OpaqueTokenIntrospector tokens) throws Exception {
        return http
                // This endpoint accepts only explicit bearer headers, never session cookies.
                .csrf(csrf -> csrf.ignoringRequestMatchers("/api/v1/transfers"))
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(HttpMethod.GET, "/actuator/health", "/actuator/health/liveness",
                                "/actuator/health/readiness").permitAll()
                        .requestMatchers(HttpMethod.GET, "/actuator/prometheus").hasRole("AUDITOR")
                        .requestMatchers(HttpMethod.POST, "/api/v1/transfers").hasRole("CUSTOMER")
                        .requestMatchers(HttpMethod.GET, "/api/v1/accounts/*/balance",
                                "/api/v1/accounts/*/activity").hasAnyRole("CUSTOMER", "AUDITOR")
                        .anyRequest().denyAll())
                .oauth2ResourceServer(o -> o.opaqueToken(t -> t.introspector(tokens)))
                .build();
    }

    // Local demo only. No implicit identity when a token is absent.
    @Bean
    OpaqueTokenIntrospector demoTokens(@Value("${paystream.alice.token:}") String alice,
                                        @Value("${paystream.bob.token:}") String bob,
                                        @Value("${paystream.auditor.token:}") String auditor) {
        var identities = new ArrayList<Identity>();
        register(identities, "alice", "ROLE_CUSTOMER", alice);
        register(identities, "bob", "ROLE_CUSTOMER", bob);
        register(identities, "auditor", "ROLE_AUDITOR", auditor);
        return token -> {
            byte[] input = token.getBytes(StandardCharsets.UTF_8);
            for (var identity : identities) {
                if (MessageDigest.isEqual(identity.token(), input)) {
                    return new DefaultOAuth2AuthenticatedPrincipal(identity.name(),
                            Map.of("sub", identity.name()), List.of(new SimpleGrantedAuthority(identity.role())));
                }
            }
            throw new BadOpaqueTokenException("Invalid access token");
        };
    }

    private record Identity(String name, String role, byte[] token) {}

    private static void register(List<Identity> identities, String name, String role, String token) {
        if (token.isEmpty()) return;
        byte[] bytes = token.getBytes(StandardCharsets.UTF_8);
        if (!token.matches("[a-f0-9]{64}") ||
                identities.stream().anyMatch(i -> MessageDigest.isEqual(i.token(), bytes))) {
            throw new IllegalArgumentException("Use a distinct 64-character lowercase hex token for each user");
        }
        identities.add(new Identity(name, role, bytes));
    }
}
