package ir.piana.cloud.utils.nats.consume;

import lombok.Getter;
import lombok.Setter;

import java.util.function.Consumer;
import java.util.function.Function;

@Getter
@Setter
public class MsgConsumer {
    private final String subscribeOn;
    private Consumer<byte[]> consumer;
    private Function<byte[], byte[]> function;

    public MsgConsumer(String subscribeOn, Consumer<byte[]> consumer) {
        this.subscribeOn = subscribeOn;
        this.consumer = consumer;
    }

    public MsgConsumer(String subscribeOn, Function<byte[], byte[]> function) {
        this.subscribeOn = subscribeOn;
        this.function = function;
    }
}
