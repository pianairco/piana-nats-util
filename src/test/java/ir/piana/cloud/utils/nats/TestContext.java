/*
package ir.piana.cloud.utils.nats;

import io.nats.client.JetStreamSubscription;
import io.nats.client.api.*;
import ir.piana.cloud.utils.nats.errors.NatsException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

@SpringBootTest(classes = TestApplicationConfig.class)
public class TestContext {
    @Autowired
    NatsUtilityService natsUtilityService;

    @Test
    void testRequestReply() throws NatsException, InterruptedException {
//        joinWait(200000);
        StreamInfo streamInfo = natsUtilityService.addStreamOrReturnExisting(
                "TRANSACTIONS",
                StorageType.File,
                RetentionPolicy.WorkQueue,
                1,
                "transactions.*");

        Optional<ConsumerInfo> consumerInfo = natsUtilityService.addConsumerOrReturnExisting(
                streamInfo.getConfig().getName(),
                "transaction-cons",
                AckPolicy.Explicit,
                Duration.ofSeconds(30),
                3,
                "transactions.order"
        );

        if (consumerInfo.isPresent()) {
            JetStreamSubscription subscription = natsUtilityService.addSubscriberOrReturnExisting(
                    consumerInfo.get(), "transactions.order").orElseThrow();

            natsUtilityService.subscribeOnForReply(
                    subscription, 1, Duration.ofSeconds(1), 100, req -> {
                        return req;
                    });
            */
/*CompletableFuture<byte[]> request = natsUtilityService.request(
                    "transactions.order", UUID.randomUUID().toString(), "Hi".getBytes(), 10);
            request.whenComplete((req, ex) -> {
                if (ex != null) {
                    ex.printStackTrace();
                } else {
                    System.out.println("replied is:" +  new String(req));
                }
            }).join();*//*

        }
    }

    public void joinWait(int millis) {
        System.out.println("Main thread started");

        // Create a single-thread executor
        ExecutorService executor = Executors.newSingleThreadExecutor();

        // Submit a task that sleeps for 3 seconds
        Future<?> future = executor.submit(() -> {
            System.out.println("Worker task started");
            try {
                Thread.sleep(millis); // Sleep for 3 seconds
            } catch (InterruptedException e) {
                System.out.println("Worker task interrupted");
            }
            System.out.println("Worker task finished");
        });

        try {
            // Wait for the task to complete
            future.get(); // Blocks until done
        } catch (InterruptedException | ExecutionException e) {
            e.printStackTrace();
        }

        // Shutdown the executor
        executor.shutdown();

        System.out.println("Main thread finished");
    }
}
*/
