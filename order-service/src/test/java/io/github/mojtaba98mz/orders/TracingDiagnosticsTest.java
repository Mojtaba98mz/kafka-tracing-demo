package io.github.mojtaba98mz.orders;

import java.lang.reflect.Field;
import java.util.Arrays;

import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "management.otlp.tracing.export.enabled=false")
class TracingDiagnosticsTest {

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", OrderTracingIntegrationTest.KAFKA::getBootstrapServers);
    }

    @Autowired
    private ApplicationContext ctx;

    @Test
    void diagnostics() {
        StringBuilder sb = new StringBuilder("DIAG");
        sb.append(" propagators=").append(Arrays.toString(
                ctx.getBeanNamesForType(io.micrometer.tracing.propagation.Propagator.class)));
        sb.append(" handlers=").append(Arrays.toString(
                ctx.getBeanNamesForType(io.micrometer.observation.ObservationHandler.class)));
        sb.append(" templates=").append(Arrays.toString(ctx.getBeanNamesForType(KafkaTemplate.class)));
        sb.append(" registries=").append(Arrays.toString(ctx.getBeanNamesForType(ObservationRegistry.class)));
        KafkaTemplate<?, ?> template = ctx.getBean(KafkaTemplate.class);
        for (String name : new String[] {"observationEnabled", "observationRegistry"}) {
            sb.append(' ').append(name).append('=').append(field(template, KafkaTemplate.class, name));
        }
        ObservationRegistry registry = ctx.getBean(ObservationRegistry.class);
        sb.append(" registryHandlers=").append(field(registry.observationConfig(),
                ObservationRegistry.ObservationConfig.class, "observationHandlers"));
        System.out.println(sb);
    }

    private static Object field(Object target, Class<?> type, String name) {
        try {
            Field f = type.getDeclaredField(name);
            f.setAccessible(true);
            return f.get(target);
        } catch (ReflectiveOperationException e) {
            return "<" + e + ">";
        }
    }
}
