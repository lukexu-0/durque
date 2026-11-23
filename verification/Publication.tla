--------------------------- MODULE Publication ---------------------------
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Cleanup

\* Two catalogs, identical (tenant, key, workflow, input), requested version 0.
\* Initially no run or definition. Each version denotes a distinct fingerprint.
Clients == {"old", "new"}
=============================================================================
