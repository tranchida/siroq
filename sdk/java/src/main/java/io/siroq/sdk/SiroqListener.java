package io.siroq.sdk;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a Siroq message listener method managed by {@link SiroqListenerContainer}.
 * Designed to integrate naturally with Spring Boot, Quarkus, or plain Java dependency injection.
 *
 * <p>Supported method signatures:
 * <ul>
 *   <li>{@code void onEvent(SiroqMessage<MyPayload> message)}</li>
 *   <li>{@code void onEvent(MyPayload payload)}</li>
 *   <li>{@code void onEvent(MyPayload payload, SiroqMessage<MyPayload> message)}</li>
 * </ul>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface SiroqListener {

    /**
     * Logical Siroq destination (wildcards {@code *} and {@code >} supported).
     */
    String destination();

    /**
     * Durable consumer group shared across application instances.
     */
    String consumerGroup();

    /**
     * Maximum concurrent unacknowledged deliveries (default {@code 32}).
     */
    int maxInFlight() default SiroqOperations.DEFAULT_MAX_IN_FLIGHT;
}
