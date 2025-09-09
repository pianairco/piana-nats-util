package ir.piana.cloud.utils.nats.consume;

import io.nats.client.JetStreamSubscription;
import io.nats.client.api.*;
import ir.piana.cloud.utils.nats.NatsUtilityService;
import ir.piana.cloud.utils.nats.errors.NatsException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

public class ConsumerManager {
    private final StorageType storageType;
    private final RetentionPolicy retentionPolicy;
    private final int replica;
    private final AckPolicy ackPolicy;
    private final Duration ackDuration;
    private final int maxDeliver;
    private final String durablePrefix;
    private final String stream;
    private final String subjectWildcard;
    private final boolean isPullBase;
    private final List<MsgConsumer> consumers;

    private ConsumerManager(
            String stream,
            String subjectWildcard,
            StorageType storageType,
            RetentionPolicy retentionPolicy,
            int replica,
            AckPolicy ackPolicy,
            Duration ackDuration,
            int maxDeliver,
            String durablePrefix,
            boolean isPullBase) {
        this.stream = stream;
        this.subjectWildcard = subjectWildcard;
        this.storageType = storageType;
        this.retentionPolicy = retentionPolicy;
        this.replica = replica;
        this.ackPolicy = ackPolicy;
        this.ackDuration = ackDuration;
        this.maxDeliver = maxDeliver;
        this.durablePrefix = durablePrefix;
        this.isPullBase = isPullBase;
        this.consumers = new ArrayList<>();
    }

    public static ConsumerManager onStream(
            String stream,
            String subjectWildcard,
            StorageType storageType,
            RetentionPolicy retentionPolicy,
            int replica,
            AckPolicy ackPolicy,
            Duration ackDuration,
            int maxDeliver,
            String durablePrefix,
            boolean isPullBase) {
        return new ConsumerManager(
                stream,
                subjectWildcard,
                storageType,
                retentionPolicy,
                replica,
                ackPolicy,
                ackDuration,
                maxDeliver,
                durablePrefix,
                isPullBase);
    }

    public ConsumerManager addConsumer(String subscribeOn, Consumer<byte[]> consumer) {
        this.consumers.add(new MsgConsumer(subscribeOn, consumer));
        return this;
    }

    public ConsumerManager addReplyConsumer(String subscribeOn, Function<byte[], byte[]> replyConsumer) {
        this.consumers.add(new MsgConsumer(subscribeOn, replyConsumer));
        return this;
    }

    public ConsumerManager start(NatsUtilityService natsUtilityService) throws NatsException {
        StreamInfo streamInfo = natsUtilityService.addStreamOrReturnExisting(
                stream, storageType, retentionPolicy, replica, subjectWildcard);

        for (AtomicInteger i = new AtomicInteger(0); i.get() < consumers.size(); i.incrementAndGet()) {
            final MsgConsumer msgConsumer = consumers.get(i.get());
            Optional<ConsumerInfo> optionalConsumerInfo = natsUtilityService.addConsumerOrReturnExisting(
                    streamInfo, durablePrefix + "-" + i,
                    ackPolicy, ackDuration, maxDeliver, msgConsumer.getSubscribeOn());
            if (optionalConsumerInfo.isPresent()) {
                Optional<JetStreamSubscription> optionalSubscription = natsUtilityService.addPullSubscriberOrReturnExisting(
                        optionalConsumerInfo.get(), msgConsumer.getSubscribeOn());
                if (optionalSubscription.isPresent()) {
                    if (msgConsumer.getConsumer() != null) {
                        natsUtilityService.subscribeOn(
                                optionalSubscription.get(), 10, Duration.ofMillis(500),
                                100, msgConsumer.getConsumer());
                    } else {
                        natsUtilityService.subscribeOnForReply(
                                optionalSubscription.get(), 10, Duration.ofMillis(500),
                                100, msgConsumer.getFunction());
                    }
                }
            }
        }
        return this;
    }
}
