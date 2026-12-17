----------------------------- MODULE Isolation -----------------------------
EXTENDS Naturals, Sequences
CONSTANT CheckBefore304

\* Atomic commits. Sequence positions are fresh UUIDs, never recycled. Each
\* revision is immutable and forkable. 0 selects current on GET only.
Tenants == {"Shop", "shop"}
Actors == Tenants \cup {"anonymous", "admin", "monitor"}
Keys == {"order", "copy"}
Ids == 1..3
Cuts == 1..2
=============================================================================
