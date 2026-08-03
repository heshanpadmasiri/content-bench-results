package tokenbench;

/** Thrown when an order event fails schema validation. */
public class ValidationException extends Exception {
    public ValidationException(String message) {
        super(message);
    }
}
