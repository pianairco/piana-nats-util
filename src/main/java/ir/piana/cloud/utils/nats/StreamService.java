package ir.piana.cloud.utils.nats;

import io.nats.client.api.StreamInfo;

public class StreamService {
    private final NatsUtilityService natsUtilityService;
    private final StreamInfo streamInfo;

    public StreamService(NatsUtilityService natsUtilityService, StreamInfo streamInfo) {
        this.natsUtilityService = natsUtilityService;
        this.streamInfo = streamInfo;
    }


}
