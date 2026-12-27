package io.siroq.sdk;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Declarative listener container that scans beans for {@link SiroqListener}-annotated methods
 * and binds them to a {@link SiroqOperations} client (works seamlessly with Spring Boot, Quarkus,
 * and {@link io.siroq.sdk.testing.MockSiroqClient}).
 */
public class SiroqListenerContainer implements AutoCloseable {

    private final SiroqOperations client;
    private final List<AutoCloseable> subscriptions = new CopyOnWriteArrayList<>();

    public SiroqListenerContainer(SiroqOperations client) {
        if (client == null) {
            throw new SiroqValidationException("client is required");
        }
        this.client = client;
    }

    /**
     * Convenience factory that creates a container and immediately registers all supplied beans.
     */
    public static SiroqListenerContainer bind(SiroqOperations client, Object... listenerBeans) {
        SiroqListenerContainer container = new SiroqListenerContainer(client);
        if (listenerBeans != null) {
            for (Object bean : listenerBeans) {
                container.register(bean);
            }
        }
        return container;
    }

    /**
     * Scans {@code listenerBean} for {@link SiroqListener}-annotated methods and starts subscriptions.
     */
    public SiroqListenerContainer register(Object listenerBean) {
        if (listenerBean == null) {
            throw new SiroqValidationException("listenerBean is required");
        }
        List<Method> listenerMethods = findListenerMethods(listenerBean.getClass());
        for (Method method : listenerMethods) {
            SiroqListener ann = method.getAnnotation(SiroqListener.class);
            AutoCloseable sub = bindMethod(listenerBean, method, ann);
            subscriptions.add(sub);
        }
        return this;
    }

    public int activeSubscriptionCount() {
        return subscriptions.size();
    }

    @Override
    public void close() {
        List<AutoCloseable> toClose = new ArrayList<>(subscriptions);
        subscriptions.clear();
        for (AutoCloseable sub : toClose) {
            try {
                sub.close();
            } catch (Exception ignored) {
                // continue closing remaining listeners
            }
        }
    }

    private List<Method> findListenerMethods(Class<?> clazz) {
        List<Method> result = new ArrayList<>();
        Class<?> current = clazz;
        while (current != null && current != Object.class) {
            for (Method method : current.getDeclaredMethods()) {
                if (method.isAnnotationPresent(SiroqListener.class)) {
                    result.add(method);
                }
            }
            current = current.getSuperclass();
        }
        return result;
    }

    private AutoCloseable bindMethod(Object bean, Method method, SiroqListener ann) {
        method.setAccessible(true);
        Class<?>[] paramTypes = method.getParameterTypes();
        Type[] genericTypes = method.getGenericParameterTypes();

        if (paramTypes.length == 1 && paramTypes[0] == SiroqMessage.class) {
            Class<?> payloadType = extractMessagePayloadType(genericTypes[0], method);
            return subscribeTyped(ann, payloadType, msg -> invokeMethod(bean, method, msg));
        }
        if (paramTypes.length == 1) {
            Class<?> payloadType = paramTypes[0];
            return subscribeTyped(ann, payloadType, msg -> invokeMethod(bean, method, msg.body()));
        }
        if (paramTypes.length == 2 && paramTypes[1] == SiroqMessage.class) {
            Class<?> payloadType = paramTypes[0];
            return subscribeTyped(ann, payloadType, msg -> invokeMethod(bean, method, msg.body(), msg));
        }

        throw new SiroqValidationException(
                "Unsupported @SiroqListener signature on " + method.getDeclaringClass().getSimpleName()
                        + "#" + method.getName()
                        + ": expected (SiroqMessage<T>), (T), or (T, SiroqMessage<T>)"
        );
    }

    private <T> AutoCloseable subscribeTyped(
            SiroqListener ann,
            Class<T> payloadType,
            SiroqMessageHandler<T> handler
    ) {
        if (payloadType == byte[].class) {
            @SuppressWarnings("unchecked")
            SiroqMessageHandler<byte[]> rawHandler = (SiroqMessageHandler<byte[]>) handler;
            return client.subscribeRaw(ann.destination(), ann.consumerGroup(), rawHandler, ann.maxInFlight());
        }
        return client.subscribeJson(
                ann.destination(),
                ann.consumerGroup(),
                payloadType,
                handler,
                ann.maxInFlight()
        );
    }

    private Class<?> extractMessagePayloadType(Type genericType, Method method) {
        if (genericType instanceof ParameterizedType pt) {
            Type[] args = pt.getActualTypeArguments();
            if (args.length == 1) {
                if (args[0] instanceof Class<?> cls) {
                    return cls;
                }
                if (args[0] instanceof ParameterizedType innerPt && innerPt.getRawType() instanceof Class<?> raw) {
                    return raw;
                }
            }
        }
        throw new SiroqValidationException(
                "@SiroqListener method " + method.getDeclaringClass().getSimpleName() + "#" + method.getName()
                        + " must specify a concrete type argument for SiroqMessage<T>"
        );
    }

    private void invokeMethod(Object bean, Method method, Object... args) throws Exception {
        try {
            method.invoke(bean, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(cause);
        }
    }
}
