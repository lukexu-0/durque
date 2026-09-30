package io.durque;

/** Weight is the deficit quantum per rotation; the quota includes speculative leases. */
public record TenantPolicy(int weight, int maxInFlight) {
    public TenantPolicy {
        if (weight < 1 || weight > 100 || maxInFlight < 1) {
            throw new IllegalArgumentException(
                    "weight must be 1..100 and maxInFlight must be positive");
        }
    }
}
