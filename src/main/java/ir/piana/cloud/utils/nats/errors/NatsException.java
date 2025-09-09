package ir.piana.cloud.utils.nats.errors;

public class NatsException extends Exception {
    public NatsException(ErrorType errorType, Throwable cause) {
        super(cause);
    }
}
