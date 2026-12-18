package io.oxmq.spring.postprocessor;

import io.lettuce.core.RedisClient;
import io.oxmq.OxmqBatchWorker;
import io.oxmq.OxmqWorker;
import io.oxmq.Worker;
import io.oxmq.client.RedisConnectionManager;
import io.oxmq.interceptor.JobInterceptor;
import io.oxmq.lua.LuaScriptManager;
import io.oxmq.metrics.OxmqMetrics;
import io.oxmq.model.Job;
import io.oxmq.serializer.JacksonJobSerializer;
import io.oxmq.serializer.JobSerializer;
import io.oxmq.spring.OxmqProperties;
import io.oxmq.spring.annotation.Header;
import io.oxmq.spring.annotation.OxListener;
import io.oxmq.spring.annotation.OxmqBatchListener;
import io.oxmq.spring.annotation.OxmqHandler;
import io.oxmq.spring.annotation.OxmqListener;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.EmbeddedValueResolverAware;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.StringValueResolver;

/**
 * Discovers Spring beans with {@link OxmqListener}, {@link OxmqBatchListener}, or class-level
 * {@link OxmqListener} with {@link OxmqHandler} methods and manages their worker lifecycles.
 */
public class OxmqListenerAnnotationBeanPostProcessor implements
        BeanPostProcessor,
        ApplicationContextAware,
        SmartLifecycle,
        EmbeddedValueResolverAware {

    private static final Logger log = LoggerFactory.getLogger(OxmqListenerAnnotationBeanPostProcessor.class);

    private ApplicationContext applicationContext;
    private StringValueResolver valueResolver;

    private RedisClient redisClient;
    private RedisConnectionManager connectionManager;
    private boolean ownsConnectionManager = false;
    private LuaScriptManager scriptManager;
    private JobSerializer serializer;
    private OxmqMetrics metrics;
    private OxmqProperties properties;

    private final List<Worker<?>> registeredWorkers = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final List<Runnable> interceptorWirers = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile boolean running = false;
    private volatile List<JobInterceptor> cachedInterceptors = null;

    private List<JobInterceptor> getJobInterceptors() {
        if (this.applicationContext == null) {
            return List.of();
        }
        if (cachedInterceptors == null) {
            synchronized (this) {
                if (cachedInterceptors == null) {
                    try {
                        Map<String, JobInterceptor> beans = this.applicationContext.getBeansOfType(JobInterceptor.class);
                        cachedInterceptors = beans.isEmpty() ? List.of() : new ArrayList<>(beans.values());
                    } catch (Exception e) {
                        log.debug("JobInterceptor lookup deferred (context initializing): {}", e.getMessage());
                        return List.of();
                    }
                }
            }
        }
        return cachedInterceptors;
    }

    public OxmqListenerAnnotationBeanPostProcessor() {
    }

    public OxmqListenerAnnotationBeanPostProcessor(RedisClient redisClient, LuaScriptManager scriptManager,
                                                   JobSerializer serializer, OxmqMetrics metrics,
                                                   OxmqProperties properties) {
        this.redisClient = redisClient;
        this.scriptManager = scriptManager;
        this.serializer = serializer;
        this.metrics = metrics;
        this.properties = properties;
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
    }

    @Override
    public void setEmbeddedValueResolver(StringValueResolver resolver) {
        this.valueResolver = resolver;
    }

    private String resolve(String value) {
        if (value == null || value.isBlank()) return value;
        return valueResolver != null ? valueResolver.resolveStringValue(value) : value;
    }

    private String resolveEffectivePrefix(String annotationPrefix) {
        String resolved = resolve(annotationPrefix);
        if (resolved != null && !resolved.isBlank()) {
            return resolved.trim();
        }
        if (properties != null && applicationContext != null) {
            return properties.resolvePrefix(applicationContext.getEnvironment());
        } else if (properties != null) {
            return properties.resolvePrefix(null);
        }
        return io.oxmq.client.QueueKeys.resolvePrefix(null);
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Class<?> targetClass = AopUtils.getTargetClass(bean);

        // 1. Check for Class-level @OxmqListener with @OxmqHandler methods
        if (targetClass.isAnnotationPresent(OxmqListener.class)) {
            OxmqListener classListener = targetClass.getAnnotation(OxmqListener.class);
            registerClassLevelListener(bean, targetClass, classListener);
        }

        // 2. Discover Method-level @OxmqListener or @OxListener
        var annotatedMethods = MethodIntrospector.selectMethods(targetClass,
                (MethodIntrospector.MetadataLookup<OxmqListener>) method -> {
                    OxmqListener oxmqListener = AnnotatedElementUtils.findMergedAnnotation(method, OxmqListener.class);
                    if (oxmqListener != null) return oxmqListener;
                    OxListener oxListener = AnnotatedElementUtils.findMergedAnnotation(method, OxListener.class);
                    if (oxListener != null) {
                        return new OxmqListener() {
                            public Class<? extends java.lang.annotation.Annotation> annotationType() { return OxmqListener.class; }
                            public String prefix() { return ""; }
                            public String queue() { return oxListener.queue(); }
                            public int concurrency() { return oxListener.concurrency(); }
                            public String concurrencyString() { return ""; }
                            public boolean virtualThreads() { return oxListener.virtualThreads() && oxListener.useVirtualThreads(); }
                            public long lockDurationMs() { return oxListener.lockDurationMs(); }
                            public long pollIntervalMs() { return oxListener.pollIntervalMs(); }
                            public int rateLimitMax() { return oxListener.rateLimitMax(); }
                            public long rateLimitDurationMs() { return oxListener.rateLimitDurationMs(); }
                            public int groupConcurrency() { return 0; }
                            public String groupConcurrencyString() { return ""; }
                            public long jobTimeoutMs() { return 0; }
                            public String jobTimeoutMsString() { return ""; }
                            public String[] jobTimeouts() { return new String[0]; }
                            public String jobTimeoutsString() { return ""; }
                        };
                    }
                    return null;
                });

        if (!annotatedMethods.isEmpty()) {
            log.debug("Found {} @OxmqListener method(s) in bean {}", annotatedMethods.size(), beanName);
        }
        for (var entry : annotatedMethods.entrySet()) {
            Method method = entry.getKey();
            OxmqListener listener = entry.getValue();
            registerMethodLevelListener(bean, method, listener);
        }

        // 3. Discover Method-level @OxmqBatchListener
        var batchMethods = MethodIntrospector.selectMethods(targetClass,
                (MethodIntrospector.MetadataLookup<OxmqBatchListener>) method ->
                        AnnotatedElementUtils.findMergedAnnotation(method, OxmqBatchListener.class));

        if (!batchMethods.isEmpty()) {
            log.debug("Found {} @OxmqBatchListener method(s) in bean {}", batchMethods.size(), beanName);
        }
        for (var entry : batchMethods.entrySet()) {
            Method method = entry.getKey();
            OxmqBatchListener batchListener = entry.getValue();
            registerBatchListenerMethod(bean, method, batchListener);
        }

        return bean;
    }

    private synchronized void resolveDependenciesIfNecessary() {
        if (this.applicationContext != null) {
            if (this.redisClient == null) {
                try {
                    this.redisClient = applicationContext.getBean("oxmqRedisClient", RedisClient.class);
                } catch (Exception e1) {
                    try {
                        this.redisClient = applicationContext.getBean(RedisClient.class);
                    } catch (Exception ignored) {}
                }
            }

            if (this.scriptManager == null) {
                try {
                    this.scriptManager = applicationContext.getBean(LuaScriptManager.class);
                } catch (Exception ignored) {
                    this.scriptManager = new LuaScriptManager();
                }
            }

            if (this.serializer == null) {
                try {
                    this.serializer = applicationContext.getBean(JobSerializer.class);
                } catch (Exception ignored) {
                    this.serializer = new JacksonJobSerializer();
                }
            }

            if (this.metrics == null) {
                try {
                    this.metrics = applicationContext.getBean(OxmqMetrics.class);
                } catch (Exception ignored) {
                    this.metrics = new OxmqMetrics(null);
                }
            }

            if (this.connectionManager == null) {
                try {
                    this.connectionManager = applicationContext.getBean(RedisConnectionManager.class);
                } catch (Exception ignored) {
                    if (this.redisClient != null) {
                        this.connectionManager = new RedisConnectionManager(redisClient);
                        this.ownsConnectionManager = true;
                    }
                }
            }

            if (this.properties == null) {
                try {
                    this.properties = applicationContext.getBean(OxmqProperties.class);
                } catch (Exception ignored) {
                    this.properties = new OxmqProperties();
                }
            }
        }
    }

    private void registerMethodLevelListener(Object bean, Method method, OxmqListener listener) {
        resolveDependenciesIfNecessary();
        if (redisClient == null && connectionManager == null) {
            log.warn("Cannot register @OxmqListener for method {}: RedisClient/RedisConnectionManager bean is not available", method);
            return;
        }

        String queueName = resolve(listener.queue());
        String prefix = resolveEffectivePrefix(listener.prefix());
        int concurrency = resolveConcurrency(listener);
        boolean useVirtualThreads = listener.virtualThreads() && (properties == null || properties.isVirtualThreads());
        long lockDurationMs = listener.lockDurationMs();
        long pollIntervalMs = listener.pollIntervalMs();

        int groupConcurrency = listener.groupConcurrency();
        if (listener.groupConcurrencyString() != null && !listener.groupConcurrencyString().isBlank()) {
            try {
                groupConcurrency = Integer.parseInt(resolve(listener.groupConcurrencyString()));
            } catch (NumberFormatException ignored) {}
        }

        long jobTimeoutMs = listener.jobTimeoutMs();
        if (listener.jobTimeoutMsString() != null && !listener.jobTimeoutMsString().isBlank()) {
            try {
                jobTimeoutMs = Long.parseLong(resolve(listener.jobTimeoutMsString()));
            } catch (NumberFormatException ignored) {}
        }

        method.setAccessible(true);
        Class<?> payloadClass = determinePayloadClass(method);

        if (this.connectionManager == null && this.redisClient != null) {
            this.connectionManager = new RedisConnectionManager(redisClient);
            this.ownsConnectionManager = true;
        }
        var builder = OxmqWorker.builder()
                .prefix(prefix)
                .queueName(queueName)
                .connectionManager(connectionManager)
                .scriptManager(scriptManager)
                .serializer(serializer)
                .metrics(metrics)
                .concurrency(concurrency)
                .groupConcurrency(groupConcurrency)
                .defaultJobTimeoutMs(jobTimeoutMs)
                .useVirtualThreads(useVirtualThreads)
                .lockDurationMs(lockDurationMs)
                .pollIntervalMs(pollIntervalMs);

        if (payloadClass != null) {
            builder.payloadClass((Class) payloadClass);
        }

        Map<String, Duration> jobTimeouts = new HashMap<>();
        if (listener.jobTimeouts() != null && listener.jobTimeouts().length > 0) {
            for (String entry : listener.jobTimeouts()) {
                parseJobTimeoutEntry(resolve(entry), jobTimeouts);
            }
        }
        if (listener.jobTimeoutsString() != null && !listener.jobTimeoutsString().isBlank()) {
            String resolved = resolve(listener.jobTimeoutsString());
            for (String entry : resolved.split(",")) {
                parseJobTimeoutEntry(entry, jobTimeouts);
            }
        }
        if (!jobTimeouts.isEmpty()) {
            builder.jobTimeouts(jobTimeouts);
        }

        if (listener.rateLimitMax() > 0 && listener.rateLimitDurationMs() > 0) {
            builder.rateLimit(listener.rateLimitMax(), Duration.ofMillis(listener.rateLimitDurationMs()));
        }

        JobMethodInvoker invoker = compileMethodInvoker(bean, method);
        builder.processor(invoker::invoke);

        Runnable buildAndRegister = () -> {
            List<JobInterceptor> interceptors = getJobInterceptors();
            if (!interceptors.isEmpty()) {
                builder.interceptors(interceptors);
            }
            Worker<?> worker = builder.build();
            registeredWorkers.add(worker);
            if (running) {
                worker.start();
            }
            log.info("Registered @OxmqListener worker for queue '{}:{}' -> {}.{}()", prefix, queueName, bean.getClass().getSimpleName(), method.getName());
        };
        if (running) {
            buildAndRegister.run();
        } else {
            interceptorWirers.add(buildAndRegister);
        }
    }

    @FunctionalInterface
    private interface JobParameterResolver {
        Object resolve(Job<?> job);
    }

    @FunctionalInterface
    private interface JobMethodInvoker {
        Object invoke(Job<?> job) throws Exception;
    }

    private record HandlerMethod(Method method, Class<?> payloadType, String name, boolean isDefault, JobMethodInvoker invoker) {}

    private void registerClassLevelListener(Object bean, Class<?> targetClass, OxmqListener listener) {
        resolveDependenciesIfNecessary();
        if (redisClient == null && connectionManager == null) {
            log.warn("Cannot register class-level @OxmqListener for class {}: RedisClient/RedisConnectionManager bean is not available", targetClass);
            return;
        }

        String queueName = resolve(listener.queue());
        String prefix = resolveEffectivePrefix(listener.prefix());
        int concurrency = resolveConcurrency(listener);
        boolean useVirtualThreads = listener.virtualThreads() && (properties == null || properties.isVirtualThreads());

        List<HandlerMethod> handlers = new ArrayList<>();
        HandlerMethod defaultHandler = null;

        for (Method method : targetClass.getDeclaredMethods()) {
            OxmqHandler handlerAnn = AnnotatedElementUtils.findMergedAnnotation(method, OxmqHandler.class);
            if (handlerAnn != null) {
                method.setAccessible(true);
                Class<?> payloadType = determinePayloadClass(method);
                JobMethodInvoker methodInvoker = compileMethodInvoker(bean, method);
                HandlerMethod hm = new HandlerMethod(method, payloadType, handlerAnn.name().trim(), handlerAnn.isDefault(), methodInvoker);
                if (handlerAnn.isDefault()) {
                    defaultHandler = hm;
                } else {
                    handlers.add(hm);
                }
            }
        }

        if (handlers.isEmpty() && defaultHandler == null) {
            return;
        }

        final HandlerMethod finalDefaultHandler = defaultHandler;

        int groupConcurrency = listener.groupConcurrency();
        if (listener.groupConcurrencyString() != null && !listener.groupConcurrencyString().isBlank()) {
            try {
                groupConcurrency = Integer.parseInt(resolve(listener.groupConcurrencyString()));
            } catch (NumberFormatException ignored) {}
        }

        long jobTimeoutMs = listener.jobTimeoutMs();
        if (listener.jobTimeoutMsString() != null && !listener.jobTimeoutMsString().isBlank()) {
            try {
                jobTimeoutMs = Long.parseLong(resolve(listener.jobTimeoutMsString()));
            } catch (NumberFormatException ignored) {}
        }

        if (this.connectionManager == null && this.redisClient != null) {
            this.connectionManager = new RedisConnectionManager(redisClient);
            this.ownsConnectionManager = true;
        }
        var classBuilder = OxmqWorker.builder()
                .prefix(prefix)
                .queueName(queueName)
                .connectionManager(connectionManager)
                .scriptManager(scriptManager)
                .serializer(serializer)
                .metrics(metrics)
                .concurrency(concurrency)
                .groupConcurrency(groupConcurrency)
                .defaultJobTimeoutMs(jobTimeoutMs)
                .useVirtualThreads(useVirtualThreads)
                .lockDurationMs(listener.lockDurationMs())
                .pollIntervalMs(listener.pollIntervalMs());

        Map<String, Duration> classJobTimeouts = new HashMap<>();
        if (listener.jobTimeouts() != null && listener.jobTimeouts().length > 0) {
            for (String entry : listener.jobTimeouts()) {
                parseJobTimeoutEntry(resolve(entry), classJobTimeouts);
            }
        }
        if (listener.jobTimeoutsString() != null && !listener.jobTimeoutsString().isBlank()) {
            String resolved = resolve(listener.jobTimeoutsString());
            for (String entry : resolved.split(",")) {
                parseJobTimeoutEntry(entry, classJobTimeouts);
            }
        }
        if (!classJobTimeouts.isEmpty()) {
            classBuilder.jobTimeouts(classJobTimeouts);
        }
        if (listener.rateLimitMax() > 0 && listener.rateLimitDurationMs() > 0) {
            classBuilder.rateLimit(listener.rateLimitMax(), Duration.ofMillis(listener.rateLimitDurationMs()));
        }

        Map<String, HandlerMethod> nameToHandler = new HashMap<>();
        Map<Class<?>, HandlerMethod> typeToHandler = new HashMap<>();
        for (HandlerMethod hm : handlers) {
            if (!hm.name().isEmpty()) {
                nameToHandler.putIfAbsent(hm.name().toLowerCase(java.util.Locale.ROOT), hm);
            }
            if (hm.payloadType() != null) {
                nameToHandler.putIfAbsent(hm.payloadType().getSimpleName().toLowerCase(java.util.Locale.ROOT), hm);
                typeToHandler.putIfAbsent(hm.payloadType(), hm);
            }
            nameToHandler.putIfAbsent(hm.method().getName().toLowerCase(), hm);
        }
        Map<String, HandlerMethod> dynamicResolutionCache = new ConcurrentHashMap<>();
        Map<Class<?>, HandlerMethod> dynamicTypeCache = new ConcurrentHashMap<>();

        classBuilder.processor(job -> {
            log.debug("ClassListener received job '{}' with data: {}", job.getName(), job.getData());
            try {
                Object data = job.getData();
                HandlerMethod targetHandler = null;

                String jobName = job.getName();
                if (jobName != null) {
                    String lowerName = jobName.toLowerCase();
                    targetHandler = nameToHandler.get(lowerName);
                    if (targetHandler == null) {
                        targetHandler = dynamicResolutionCache.computeIfAbsent(lowerName, k -> {
                            for (HandlerMethod hm : handlers) {
                                if (hm.payloadType() != null) {
                                    String typeName = hm.payloadType().getSimpleName().toLowerCase();
                                    if (typeName.startsWith(k) || hm.method().getName().toLowerCase().contains(k)) {
                                        return hm;
                                    }
                                }
                            }
                            return null;
                        });
                    }
                }

                if (targetHandler == null && data != null) {
                    Class<?> dataClass = data.getClass();
                    targetHandler = typeToHandler.get(dataClass);
                    if (targetHandler == null) {
                        targetHandler = dynamicTypeCache.computeIfAbsent(dataClass, k -> {
                            for (HandlerMethod hm : handlers) {
                                if (hm.payloadType() != null && hm.payloadType().isAssignableFrom(k)) {
                                    return hm;
                                }
                            }
                            return null;
                        });
                    }
                }

                if (targetHandler == null && finalDefaultHandler != null) {
                    targetHandler = finalDefaultHandler;
                }

                if (targetHandler == null) {
                    throw new IllegalStateException("No matching @OxmqHandler found on " + bean.getClass().getSimpleName()
                            + " for job '" + job.getName() + "' and payload type: " + (data != null ? data.getClass().getName() : "null"));
                }
                log.debug("Invoking handler method {}.{}() for job '{}'", bean.getClass().getSimpleName(), targetHandler.method().getName(), job.getName());
                return targetHandler.invoker().invoke(job);
            } catch (Throwable t) {
                log.error("Exception in class-level listener processor for job '{}'", job.getName(), t);
                throw t;
            }
        });

        Runnable buildAndRegister = () -> {
            List<JobInterceptor> interceptors = getJobInterceptors();
            if (!interceptors.isEmpty()) {
                classBuilder.interceptors(interceptors);
            }
            Worker<?> worker = classBuilder.build();
            registeredWorkers.add(worker);
            if (running) {
                worker.start();
            }
            log.info("Registered class-level @OxmqListener with {} @OxmqHandler(s) for queue '{}:{}' -> {}",
                    handlers.size(), prefix, queueName, bean.getClass().getSimpleName());
        };
        if (running) {
            buildAndRegister.run();
        } else {
            interceptorWirers.add(buildAndRegister);
        }
    }

    private void registerBatchListenerMethod(Object bean, Method method, OxmqBatchListener batchListener) {
        resolveDependenciesIfNecessary();
        if (redisClient == null && connectionManager == null) {
            log.warn("Cannot register @OxmqBatchListener for method {}: RedisClient/RedisConnectionManager bean is not available", method);
            return;
        }

        String queueName = resolve(batchListener.queue());
        String prefix = resolveEffectivePrefix(batchListener.prefix());
        int batchSize = batchListener.batchSize();
        if (batchListener.batchSizeString() != null && !batchListener.batchSizeString().isBlank()) {
            try {
                batchSize = Integer.parseInt(resolve(batchListener.batchSizeString()));
            } catch (NumberFormatException ignored) {}
        }

        int concurrency = batchListener.concurrency();
        if (batchListener.concurrencyString() != null && !batchListener.concurrencyString().isBlank()) {
            try {
                concurrency = Integer.parseInt(resolve(batchListener.concurrencyString()));
            } catch (NumberFormatException ignored) {}
        }

        long maxBatchBytes = batchListener.maxBatchBytes();
        if (batchListener.maxBatchBytesString() != null && !batchListener.maxBatchBytesString().isBlank()) {
            try {
                maxBatchBytes = Long.parseLong(resolve(batchListener.maxBatchBytesString()));
            } catch (NumberFormatException ignored) {}
        }

        int minBatchSize = batchListener.minBatchSize();
        if (batchListener.minBatchSizeString() != null && !batchListener.minBatchSizeString().isBlank()) {
            try {
                minBatchSize = Integer.parseInt(resolve(batchListener.minBatchSizeString()));
            } catch (NumberFormatException ignored) {}
        }

        long batchTimeoutMs = batchListener.batchTimeoutMs();
        if (batchListener.batchTimeoutMsString() != null && !batchListener.batchTimeoutMsString().isBlank()) {
            try {
                batchTimeoutMs = Long.parseLong(resolve(batchListener.batchTimeoutMsString()));
            } catch (NumberFormatException ignored) {}
        }

        boolean groupAffinity = batchListener.groupAffinity();
        if (batchListener.groupAffinityString() != null && !batchListener.groupAffinityString().isBlank()) {
            groupAffinity = Boolean.parseBoolean(resolve(batchListener.groupAffinityString()));
        }

        int groupConcurrency = batchListener.groupConcurrency();
        if (batchListener.groupConcurrencyString() != null && !batchListener.groupConcurrencyString().isBlank()) {
            try {
                groupConcurrency = Integer.parseInt(resolve(batchListener.groupConcurrencyString()));
            } catch (NumberFormatException ignored) {}
        }

        method.setAccessible(true);
        Parameter[] params = method.getParameters();

        Class<?> payloadClass = null;
        boolean expectsJobs = false;
        if (params.length == 1) {
            Class<?> paramType = params[0].getType();
            if (List.class.isAssignableFrom(paramType)) {
                Type genericType = params[0].getParameterizedType();
                if (genericType instanceof ParameterizedType pt) {
                    Type[] typeArgs = pt.getActualTypeArguments();
                    if (typeArgs.length > 0) {
                        Type itemType = typeArgs[0];
                        if (itemType instanceof ParameterizedType pt2) {
                            expectsJobs = Job.class.isAssignableFrom((Class<?>) pt2.getRawType());
                            Type[] jobArgs = pt2.getActualTypeArguments();
                            if (jobArgs.length > 0 && jobArgs[0] instanceof Class<?> clazz) {
                                payloadClass = clazz;
                            }
                        } else if (itemType instanceof Class<?> clazz) {
                            if (Job.class.isAssignableFrom(clazz)) {
                                expectsJobs = true;
                            } else {
                                payloadClass = clazz;
                            }
                        }
                    }
                }
            }
        }

        final Class<?> targetPayloadClass = payloadClass;
        final boolean finalExpectsJobs = expectsJobs;

        if (this.connectionManager == null && this.redisClient != null) {
            this.connectionManager = new RedisConnectionManager(redisClient);
            this.ownsConnectionManager = true;
        }
        var batchBuilder = OxmqBatchWorker.builder()
                .prefix(prefix)
                .queueName(queueName)
                .batchSize(batchSize)
                .minBatchSize(minBatchSize)
                .batchTimeoutMs(batchTimeoutMs)
                .groupAffinity(groupAffinity)
                .groupConcurrency(groupConcurrency)
                .concurrency(concurrency)
                .maxBatchBytes(maxBatchBytes)
                .connectionManager(connectionManager)
                .scriptManager(scriptManager)
                .serializer(serializer)
                .metrics(metrics)
                .useVirtualThreads(batchListener.virtualThreads() && (properties == null || properties.isVirtualThreads()))
                .lockDurationMs(batchListener.lockDurationMs())
                .pollIntervalMs(batchListener.pollIntervalMs());

        if (payloadClass != null) {
            batchBuilder.payloadClass((Class) payloadClass);
        }

        BatchMethodInvoker batchInvoker = compileBatchMethodInvoker(bean, method, payloadClass, expectsJobs);
        batchBuilder.processor(batchInvoker::invoke);

        final int finalBatchSize = batchSize;
        Runnable buildAndRegister = () -> {
            List<JobInterceptor> interceptors = getJobInterceptors();
            if (!interceptors.isEmpty()) {
                batchBuilder.interceptors(interceptors);
            }
            Worker<?> worker = batchBuilder.build();
            registeredWorkers.add(worker);
            if (running) {
                worker.start();
            }
            log.info("Registered @OxmqBatchListener worker for queue '{}:{}' (batchSize: {}) -> {}.{}()",
                    prefix, queueName, finalBatchSize, bean.getClass().getSimpleName(), method.getName());
        };
        if (running) {
            buildAndRegister.run();
        } else {
            interceptorWirers.add(buildAndRegister);
        }
    }

    private JobMethodInvoker compileMethodInvoker(Object bean, Method method) {
        Parameter[] parameters = method.getParameters();
        if (parameters.length == 0) {
            return job -> {
                try {
                    return method.invoke(bean);
                } catch (java.lang.reflect.InvocationTargetException ite) {
                    Throwable target = ite.getTargetException();
                    if (target instanceof Exception ex) throw ex;
                    if (target instanceof Error err) throw err;
                    throw ite;
                }
            };
        }

        JobParameterResolver[] resolvers = new JobParameterResolver[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            resolvers[i] = compileParameterResolver(parameters[i]);
        }

        return job -> {
            Object[] args = new Object[resolvers.length];
            for (int i = 0; i < resolvers.length; i++) {
                args[i] = resolvers[i].resolve(job);
            }
            try {
                return method.invoke(bean, args);
            } catch (java.lang.reflect.InvocationTargetException ite) {
                Throwable target = ite.getTargetException();
                if (target instanceof Exception ex) throw ex;
                if (target instanceof Error err) throw err;
                throw ite;
            }
        };
    }

    private JobParameterResolver compileParameterResolver(Parameter parameter) {
        Header header = parameter.getAnnotation(Header.class);
        if (header != null) {
            String name = header.value();
            boolean required = header.required();
            JobParameterResolver headerResolver;
            if (name.equalsIgnoreCase("id") || name.equalsIgnoreCase("jobId")) {
                headerResolver = Job::getId;
            } else if (name.equalsIgnoreCase("name") || name.equalsIgnoreCase("jobName")) {
                headerResolver = Job::getName;
            } else if (name.equalsIgnoreCase("timestamp")) {
                headerResolver = Job::getTimestamp;
            } else if (name.equalsIgnoreCase("attemptsMade") || name.equalsIgnoreCase("attempts")) {
                headerResolver = Job::getAttemptsMade;
            } else if (name.equalsIgnoreCase("queue") || name.equalsIgnoreCase("queueName")) {
                headerResolver = Job::getQueueName;
            } else if (name.equalsIgnoreCase("parentKey")) {
                headerResolver = Job::getParentKey;
            } else {
                throw new IllegalArgumentException("Unknown @Header name '" + name + "' on parameter '" + parameter.getName() + "'");
            }
            return job -> {
                Object val = headerResolver.resolve(job);
                if (required && val == null) {
                    throw new IllegalArgumentException("Required @Header '" + name + "' is missing on job " + job.getId());
                }
                return val;
            };
        }

        Class<?> type = parameter.getType();
        if (Job.class.isAssignableFrom(type)) {
            return job -> job;
        }

        return job -> {
            Object data = job.getData();
            if (data == null) {
                return null;
            }
            if (type.isInstance(data)) {
                return data;
            }
            return convertPayload(data, type);
        };
    }

    @FunctionalInterface
    private interface BatchMethodInvoker {
        Object invoke(List<? extends Job<?>> jobs) throws Exception;
    }

    private BatchMethodInvoker compileBatchMethodInvoker(Object bean, Method method, Class<?> targetPayloadClass, boolean expectsJobs) {
        Parameter[] params = method.getParameters();
        if (params.length == 0) {
            return jobs -> {
                try {
                    return method.invoke(bean);
                } catch (java.lang.reflect.InvocationTargetException ite) {
                    Throwable target = ite.getTargetException();
                    if (target instanceof Exception ex) throw ex;
                    if (target instanceof Error err) throw err;
                    throw ite;
                }
            };
        } else if (params.length == 1) {
            Class<?> paramType = params[0].getType();
            if (List.class.isAssignableFrom(paramType)) {
                if (expectsJobs) {
                    if (targetPayloadClass != null) {
                        return jobs -> {
                            for (Job<?> j : jobs) {
                                if (j.getData() != null && !targetPayloadClass.isInstance(j.getData())) {
                                    Object converted = convertPayload(j.getData(), targetPayloadClass);
                                    ((Job<Object>) j).setData(converted);
                                }
                            }
                            try {
                                return method.invoke(bean, jobs);
                            } catch (java.lang.reflect.InvocationTargetException ite) {
                                Throwable target = ite.getTargetException();
                                if (target instanceof Exception ex) throw ex;
                                if (target instanceof Error err) throw err;
                                throw ite;
                            }
                        };
                    } else {
                        return jobs -> {
                            try {
                                return method.invoke(bean, jobs);
                            } catch (java.lang.reflect.InvocationTargetException ite) {
                                Throwable target = ite.getTargetException();
                                if (target instanceof Exception ex) throw ex;
                                if (target instanceof Error err) throw err;
                                throw ite;
                            }
                        };
                    }
                } else {
                    return jobs -> {
                        List<Object> payloads = new ArrayList<>(jobs.size());
                        for (Job<?> j : jobs) {
                            Object data = targetPayloadClass != null ? convertPayload(j.getData(), targetPayloadClass) : j.getData();
                            payloads.add(data);
                        }
                        try {
                            return method.invoke(bean, payloads);
                        } catch (java.lang.reflect.InvocationTargetException ite) {
                            Throwable target = ite.getTargetException();
                            if (target instanceof Exception ex) throw ex;
                            if (target instanceof Error err) throw err;
                            throw ite;
                        }
                    };
                }
            } else {
                throw new IllegalArgumentException(
                        "@OxmqBatchListener single parameter must be a List<T> or List<Job<T>>, got " + paramType.getName() + " on " + method);
            }
        } else {
            throw new IllegalArgumentException("@OxmqBatchListener method must have 0 or 1 parameter: " + method);
        }
    }

    private Object convertPayload(Object data, Class<?> targetClass) {
        if (data == null || targetClass == null || targetClass.isInstance(data)) {
            return data;
        }
        if (data instanceof String str) {
            return serializer.deserialize(str, targetClass);
        }
        if (serializer instanceof JacksonJobSerializer jackson) {
            return jackson.getObjectMapper().convertValue(data, targetClass);
        }
        String json = serializer.serialize(data);
        return serializer.deserialize(json, targetClass);
    }

    private Class<?> determinePayloadClass(Method method) {
        Parameter[] params = method.getParameters();
        for (Parameter param : params) {
            if (param.getAnnotation(Header.class) != null) continue;
            Class<?> type = param.getType();
            if (Job.class.isAssignableFrom(type)) {
                Type genericType = param.getParameterizedType();
                if (genericType instanceof ParameterizedType pt) {
                    Type[] typeArgs = pt.getActualTypeArguments();
                    if (typeArgs.length > 0 && typeArgs[0] instanceof Class<?> clazz) {
                        return clazz;
                    }
                }
            } else {
                return type;
            }
        }
        return null;
    }

    private int resolveConcurrency(OxmqListener listener) {
        if (listener.concurrencyString() != null && !listener.concurrencyString().isBlank()) {
            try {
                return Integer.parseInt(resolve(listener.concurrencyString()));
            } catch (NumberFormatException ignored) {}
        }
        return listener.concurrency() > 0 ? listener.concurrency() : (properties != null ? properties.getDefaultConcurrency() : 20);
    }

    @Override
    public synchronized void start() {
        if (!running) {
            if (!interceptorWirers.isEmpty()) {
                List<Runnable> pending = new ArrayList<>(interceptorWirers);
                interceptorWirers.clear();
                for (Runnable wirer : pending) {
                    wirer.run();
                }
            }
            log.info("Starting {} OxMQ listener worker(s)...", registeredWorkers.size());
            for (Worker<?> worker : registeredWorkers) {
                worker.start();
            }
            running = true;
        }
    }

    @Override
    public synchronized void stop() {
        if (running) {
            log.info("Stopping {} OxMQ listener worker(s)...", registeredWorkers.size());
            for (Worker<?> worker : registeredWorkers) {
                worker.close();
            }
            running = false;
        }
        if (ownsConnectionManager && connectionManager != null && !connectionManager.isClosed()) {
            connectionManager.close();
            ownsConnectionManager = false;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1000;
    }

    @Override
    public boolean isAutoStartup() {
        return true;
    }

    public List<Worker<?>> getRegisteredWorkers() {
        return registeredWorkers;
    }

    private void parseJobTimeoutEntry(String entry, Map<String, Duration> map) {
        if (entry == null || entry.isBlank()) return;
        String[] parts = entry.split(":", 2);
        if (parts.length == 2) {
            try {
                String taskName = parts[0].trim();
                long ms = Long.parseLong(parts[1].trim());
                map.put(taskName, Duration.ofMillis(ms));
            } catch (NumberFormatException ignored) {}
        }
    }
}
