package io.durque;

/** Global token bucket. Each admitted physical attempt consumes one token. */
public record BucketPolicy(int capacity, double tokensPerSecond) {
    public BucketPolicy {
        if (capacity < 1 || !Double.isFinite(tokensPerSecond) || tokensPerSecond <= 0) {
            throw new IllegalArgumentException(
                    "capacity and tokensPerSecond must be finite and positive");
        }
    }
}
