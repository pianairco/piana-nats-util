package ir.piana.cloud.netty;

import io.nats.client.JetStreamSubscription;
import io.nats.client.api.*;
import ir.piana.cloud.utils.nats.NatsUtilityService;
import ir.piana.cloud.utils.nats.errors.NatsException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

public class App {
    public static void main(String[] args) throws NatsException {

        System.out.println("Hello World!");

        NatsUtilityService natsUtilityService = NatsUtilityService.createConnection(
                "localhost", 4222);
        StreamInfo streamInfo = natsUtilityService.addStreamOrReturnExisting(
                "TRANSACTIONS", StorageType.File, RetentionPolicy.WorkQueue,
                1, "transactions.*");

        Optional<ConsumerInfo> consumerInfo = natsUtilityService.addConsumerOrReturnExisting(
                streamInfo, "transactions-new",
                AckPolicy.Explicit, Duration.ofSeconds(3), 3, "transactions.new");

        if (consumerInfo.isPresent()) {
            Optional<JetStreamSubscription> subscription = natsUtilityService.addPullSubscriberOrReturnExisting(
                    consumerInfo.get(), "transactions.new");
            subscription.ifPresent(sub -> natsUtilityService.subscribeOn(
                    sub, 10, Duration.ofMillis(500), 100, bytes -> {
                        System.out.println("from sub1: " + new String(bytes, StandardCharsets.UTF_8));
                    }));
        }

        Optional<ConsumerInfo> consumerInfo2 = natsUtilityService.addConsumerOrReturnExisting(
                streamInfo, "transactions-new",
                AckPolicy.Explicit, Duration.ofSeconds(3), 3, "transactions.new");

        if (consumerInfo2.isPresent()) {
            Optional<JetStreamSubscription> subscription2 = natsUtilityService.addPullSubscriberOrReturnExisting(
                    consumerInfo2.get(), "transactions.new");
            subscription2.ifPresent(sub -> natsUtilityService.subscribeOn(
                    sub, 10, Duration.ofMillis(500), 100, bytes -> {
                        System.out.println("from sub2: " + new String(bytes, StandardCharsets.UTF_8));
                    }));
        }
    }
}
