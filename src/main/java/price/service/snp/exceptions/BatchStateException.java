package price.service.snp.exceptions;

/**
 * Thrown when batch operations are invoked in an invalid order or state.
 */
public class BatchStateException extends RuntimeException {
    public BatchStateException(String message) {
        super(message);
    }
}
