package ir.piana.cloud.utils.nats;

import io.nats.client.*;
import io.nats.client.api.*;
import io.nats.client.impl.NatsMessage;
import ir.piana.cloud.utils.nats.errors.ErrorType;
import ir.piana.cloud.utils.nats.errors.NatsException;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Function;

public class NatsUtilityService {
    private final Connection connection;
    private final JetStream js;
    private final JetStreamManagement jsm;


    private static final ExecutorService vts = Executors.newVirtualThreadPerTaskExecutor();

    private NatsUtilityService(
            Connection connection,
            JetStream js,
            JetStreamManagement jsm,
            Dispatcher replyDispatcher) {
        this.connection = connection;
        this.js = js;
        this.jsm = jsm;
    }

    public static NatsUtilityService createConnection(
            String host, int port) throws NatsException {
        try {
            Connection connection = Nats.connect(String.format("nats://%s:%s", host, port));
            return new NatsUtilityService(
                    connection, connection.jetStream(),
                    connection.jetStreamManagement(), connection.createDispatcher());
        } catch (IOException | InterruptedException e) {
            throw new NatsException(ErrorType.OPEN_CONNECTION, e);
        }
    }

    public Dispatcher createDispatcher() {
        return connection.createDispatcher();
    }

    public void close() throws NatsException {
        try {
            connection.close();
        } catch (InterruptedException e) {
            throw new NatsException(ErrorType.CLOSE_CONNECTION, e);
        }
    }

    public Optional<StreamInfo> checkAnyStreamCoverSubject(String subject) throws NatsException {
        try {
            List<StreamInfo> streams = jsm.getStreams();
            for (StreamInfo info : streams) {
                List<String> subjects = info.getConfig().getSubjects();

                for (String subj : subjects) {
                    if (subjectMatches(subj, subject)) {
                        System.out.printf("Subject '%s' is already covered by stream '%s'%n",
                                subject, info.getConfig().getName());
                        return Optional.of(info);
                    }
                }
            }
            System.out.println("No existing stream covers this subject. Safe to create a new stream.");
            return Optional.empty();
        } catch (IOException e) {
            throw new NatsException(ErrorType.IO_ON_CONNECTION, e);
        } catch (JetStreamApiException e) {
            throw new NatsException(ErrorType.JET_STREAM_API, e);
        }
    }

    // Simple wildcard matcher (* and >)
    private static boolean subjectMatches(String existing, String target) {
        String[] eTokens = existing.split("\\.");
        String[] tTokens = target.split("\\.");

        for (int i = 0; i < eTokens.length; i++) {
            if (i >= tTokens.length) return false;
            String e = eTokens[i];
            if (e.equals(">")) return true;           // match rest
            if (e.equals("*")) continue;             // match single token
            if (!e.equals(tTokens[i])) return false;
        }
        return eTokens.length == tTokens.length;
    }

    public StreamInfo addStreamOrReturnExisting(
            String streamName,
            StorageType storageType,
            RetentionPolicy retentionPolicy,
            int replicaCount,
            String... subjects) throws NatsException {
        try {
            return jsm.getStreamInfo(streamName);
        } catch (IOException e) {
            throw new NatsException(ErrorType.IO_ON_CONNECTION, e);
        } catch (JetStreamApiException e) {
            if (e.getErrorCode() == 404) { // Stream not found
                System.out.println("Stream does not exist, creating...");

                // Define stream configuration
                StreamConfiguration streamConfig = StreamConfiguration.builder()
                        .name(streamName)
                        .storageType(storageType)      // persist to disk
                        .subjects(subjects)
                        .retentionPolicy(retentionPolicy) // workq for pull-based work queue
                        .replicas(replicaCount)                        // adjust for HA
                        .build();

                // Create stream
                StreamInfo streamInfo = null;
                try {
                    streamInfo = jsm.addStream(streamConfig);
                    System.out.println("Stream created: " + streamInfo.getConfig().getName());
                    return streamInfo;
                } catch (IOException ex) {
                    throw new NatsException(ErrorType.IO_ON_CONNECTION, ex); // Other error
                } catch (JetStreamApiException ex) {
                    if (e.getErrorCode() == 409) { // Stream not found
                        throw new NatsException(ErrorType.JET_STREAM_API_ON_ADD_STREAM_BECAUSE_SUBJECT_DUPLICATION, ex); // Other error
                    }
                    throw new NatsException(ErrorType.JET_STREAM_API_ON_ADD_STREAM, ex); // Other error
                }
            } else {
                throw new NatsException(ErrorType.JET_STREAM_API_ON_STREAM_INFO, e); // Other error
            }
        }
    }

    public Optional<ConsumerInfo> addConsumerOrReturnExisting(
            StreamInfo streamInfo,
            String consumerName,
            AckPolicy ackPolicy,
            Duration ackWait,
            int maxDeliver, String subject) throws NatsException {
        ConsumerInfo consumerInfo;
        try {
            consumerInfo = jsm.getConsumerInfo(streamInfo.getConfig().getName(), consumerName);
            return Optional.of(consumerInfo);
        } catch (IOException e) {
            throw new NatsException(ErrorType.IO_ON_CONNECTION, e);
        } catch (JetStreamApiException e) {
            if (e.getErrorCode() == 404) {
                try {
                    System.out.println("Creating pull consumer: " + consumerName);
                    ConsumerConfiguration cc = ConsumerConfiguration.builder()
                            .durable(consumerName)
                            .filterSubject(subject)
                            .ackPolicy(ackPolicy) // must ACK each message
                            .ackWait(ackWait) // retry if not ACKed
                            .maxDeliver(maxDeliver) // redeliver up to maxDeliver times
                            .build();
                    consumerInfo = jsm.addOrUpdateConsumer(streamInfo.getConfig().getName(), cc);
                    return Optional.of(consumerInfo);
                } catch (IOException ex) {
                    throw new NatsException(ErrorType.IO_ON_CONNECTION, ex);
                } catch (JetStreamApiException ex) {
                    throw new NatsException(ErrorType.JET_STREAM_API_ON_ADD_CONSUMER, ex);
                }
            } else {
                throw new NatsException(ErrorType.JET_STREAM_API_ON_CONSUMER_INFO, e);
            }
        }
    }

    public Optional<JetStreamSubscription> addPullSubscriberOrReturnExisting(
            ConsumerInfo consumerInfo,
            String subject) throws NatsException {
        if (consumerInfo != null) {
            // 4. Subscribe with pull consumer
            try {
                return Optional.of(js.subscribe(
                        subject,
                        PullSubscribeOptions.builder()
                                .durable(consumerInfo.getName())
                                .stream(consumerInfo.getStreamName())
                                .build()
                ));
            } catch (IOException e) {
                throw new NatsException(ErrorType.IO_ON_CONNECTION, e);
            } catch (JetStreamApiException e) {
                throw new NatsException(ErrorType.JET_STREAM_API, e);
            } catch (Throwable e) {
                throw new NatsException(ErrorType.UNTRACKED_EXCEPTION, e);
            }
        }
        return Optional.empty();
    }

    public Future<Object> subscribeOn(
            JetStreamSubscription subscription,
            int batchSize,
            Duration duration,
            int concurrencyLimit,
            Consumer<byte[]> consumer) {
        Semaphore limit = new Semaphore(concurrencyLimit > 0 ? concurrencyLimit : Integer.MAX_VALUE);
        System.out.println("Hybrid pull consumer started...");

        return vts.submit(() -> {
            while (true) {
                // fetch in small batches, responsive
                List<Message> messages = subscription.fetch(batchSize, duration);

                for (Message msg : messages) {
                    try {
                        limit.acquire();
                        vts.submit(() -> {
                            try {
                                String txn = new String(msg.getData());
                                System.out.printf("Processing txn: %s in %s%n",
                                        txn, Thread.currentThread());

                                consumer.accept(msg.getData());

                                msg.ack();
                            } catch (Exception e) {
                                msg.nak(); // retry later
                            } finally {
                                limit.release();
                            }
                        });
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        });
    }

    @SuppressWarnings("InfiniteLoopStatement")
    public Future<byte[]> subscribeOnForReply(
            JetStreamSubscription subscription,
            int batchSize,
            Duration duration,
            int concurrencyLimit,
            Function<byte[], byte[]> function) {
        Semaphore limit = new Semaphore(concurrencyLimit > 0 ? concurrencyLimit : Integer.MAX_VALUE);
        System.out.println("Hybrid pull consumer started...");

        return vts.submit(() -> {
            while (true) {
                // fetch in small batches, responsive
                List<Message> messages = subscription.fetch(batchSize, duration);

                for (Message msg : messages) {
                    try {
                        limit.acquire();
                        vts.submit(() -> {
                            try {
                                String txn = new String(msg.getData());
                                System.out.printf("Processing txn: %s in %s%n",
                                        txn, Thread.currentThread());

                                if (msg.getHeaders() != null && msg.getHeaders().containsKey("X-REPLY-TO")) {
                                    byte[] response = function.apply(msg.getData());
                                    List<String> replyToList = msg.getHeaders().get("X-REPLY-TO");
                                    if (replyToList != null && !replyToList.isEmpty()) {
                                        connection.publish(replyToList.getFirst(), response);
                                    }
                                    msg.ack();
                                } else {
                                    //ToDo
                                    System.out.println("No REPLY-TO header found");
                                    msg.ack(); // retry later
                                }

                            } catch (Exception e) {
                                msg.nak(); // retry later
                            } finally {
                                limit.release();
                            }
                        });
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        });
    }

    public void publish(String subject, byte[] message) {
        connection.publish(subject, message);
    }

    public void publish(NatsMessage natsMessage) {
        connection.publish(natsMessage);
    }

    public String createInbox() {
        return connection.createInbox();
    }
}

