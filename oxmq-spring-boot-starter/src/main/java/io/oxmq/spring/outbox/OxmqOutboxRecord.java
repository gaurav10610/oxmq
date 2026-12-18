package io.oxmq.spring.outbox;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Represents a persistent outbox record stored in an RDBMS transaction alongside business data.
 */
public class OxmqOutboxRecord {

    public enum Status {
        PENDING,
        PUBLISHED,
        FAILED
    }

    private volatile String id;
    private volatile String queueName;
    private volatile String jobName;
    private volatile String payloadJson;
    private volatile String optionsJson;
    private volatile String groupKey;
    private volatile Status status = Status.PENDING;
    private volatile int attempts = 0;
    private volatile Instant createdAt = Instant.now();
    private volatile Instant publishedAt;
    private volatile String lastError;

    public OxmqOutboxRecord() {
        this.id = UUID.randomUUID().toString();
    }

    public OxmqOutboxRecord(String queueName, String jobName, String payloadJson, String optionsJson, String groupKey) {
        this();
        this.queueName = queueName;
        this.jobName = jobName;
        this.payloadJson = payloadJson;
        this.optionsJson = optionsJson;
        this.groupKey = groupKey;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getQueueName() {
        return queueName;
    }

    public void setQueueName(String queueName) {
        this.queueName = queueName;
    }

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName;
    }

    public String getPayloadJson() {
        return payloadJson;
    }

    public void setPayloadJson(String payloadJson) {
        this.payloadJson = payloadJson;
    }

    public String getOptionsJson() {
        return optionsJson;
    }

    public void setOptionsJson(String optionsJson) {
        this.optionsJson = optionsJson;
    }

    public String getGroupKey() {
        return groupKey;
    }

    public void setGroupKey(String groupKey) {
        this.groupKey = groupKey;
    }

    public Status getStatus() {
        return status;
    }

    public void setStatus(Status status) {
        this.status = status;
    }

    public int getAttempts() {
        return attempts;
    }

    public void setAttempts(int attempts) {
        this.attempts = attempts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public void setPublishedAt(Instant publishedAt) {
        this.publishedAt = publishedAt;
    }

    public String getLastError() {
        return lastError;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }
}
