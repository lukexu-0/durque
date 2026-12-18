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
Root == <<0, 0>>
Origins == {Root} \cup (Ids \X Cuts)
VARIABLES runs, cached
vars == <<runs, cached>>
Init == runs = <<>> /\ cached = <<>>
Denied(p) == IF p = "anonymous" THEN <<401>> ELSE <<403>>

\* Only a successful GET returns a representation. Both 200 and 304 reveal
\* the UUID and revision. The mutant bypasses just the tenant guard on a hit.
Get(p, id, cut) ==
    IF p \notin Tenants THEN Denied(p)
    ELSE IF id \notin DOMAIN runs \/ cut > runs[id].rev THEN <<404>>
    ELSE LET tag == <<id, IF cut = 0 THEN runs[id].rev ELSE cut>>
             owned == runs[id].tenant = p
         IN IF cached = tag /\ (CheckBefore304 => owned) THEN <<304, tag>>
            ELSE IF owned THEN <<200, tag>> ELSE <<404>>

\* Submission and fork share the (tenant,key) index. One fixed workflow and
\* input; a different parent UUID or revision is still a conflicting request.
ByKey(t, k) == {id \in DOMAIN runs : runs[id].tenant = t /\ runs[id].key = k}
Write(p, t, k, origin) ==
    IF p \notin Tenants THEN Denied(p)
    ELSE IF p # t THEN <<403>>
    ELSE IF origin # Root /\ (origin[1] \notin DOMAIN runs \/ runs[origin[1]].tenant # p
                              \/ origin[2] > runs[origin[1]].rev) THEN <<404>>
    ELSE IF ByKey(t, k) = {} THEN <<202, Len(runs) + 1>>
    ELSE LET id == CHOOSE i \in ByKey(t, k) : TRUE
         IN IF runs[id].origin = origin THEN <<202, id>> ELSE <<409>>

\* Only first publication mutates the index. Replays and denials are checked
\* below as observations, without multiplying states by the last request.
Publish(t, k, origin) ==
    /\ Len(runs) < 3
    /\ Write(t, t, k, origin) = <<202, Len(runs) + 1>>
    /\ runs' = Append(runs, [tenant |-> t, key |-> k, rev |-> 1, origin |-> origin])
    /\ UNCHANGED cached

Change(id) ==
    /\ runs[id].rev < 2
    /\ runs' = [runs EXCEPT ![id].rev = @ + 1]
    /\ UNCHANGED cached

\* The caller can retain a learned validator across a commit or token switch.
Remember(id, cut) ==
    LET reply == Get(runs[id].tenant, id, cut) IN
    /\ reply[1] = 200 /\ cached' = reply[2]
    /\ UNCHANGED runs

Next == \/ \E t \in Tenants, k \in Keys, o \in Origins : Publish(t, k, o)
        \/ \E id \in DOMAIN runs : Change(id) \/ \E cut \in 0..2 : Remember(id, cut)
        \/ cached # <<>> /\ cached' = <<>> /\ UNCHANGED runs

\* A foreign UUID must look exactly like an absent UUID, even for a matching
\* validator or a fork key already used by the caller. Roles are not hierarchical.
TenantIsolation ==
    /\ \A p \in Actors, id \in Ids :
        (id \notin DOMAIN runs \/ runs[id].tenant # p) =>
            LET failure == IF p \in Tenants THEN <<404>> ELSE Denied(p) IN
            /\ \A cut \in 0..2 : Get(p, id, cut) = failure
            /\ \A cut \in Cuts, k \in Keys : Write(p, p, k, <<id, cut>>) = failure
    /\ \A p \in Actors, t \in Tenants, k \in Keys : p # t => Write(p, t, k, Root) = Denied(p)

ValidatorSafety ==
    \A id \in DOMAIN runs, cut \in 0..2 :
        LET r == runs[id]
            tag == <<id, IF cut = 0 THEN r.rev ELSE cut>>
        IN Get(r.tenant, id, cut) = IF cut > r.rev THEN <<404>>
                                     ELSE <<IF tag = cached THEN 304 ELSE 200, tag>>

ScopedKeys ==
    /\ \A t \in Tenants, k \in Keys :
        ByKey(t, k) = {} => Write(t, t, k, Root) = <<202, Len(runs) + 1>>
    /\ \A id \in DOMAIN runs :
        LET r == runs[id]
            src == r.origin[1]
        IN /\ ByKey(r.tenant, r.key) = {id}
           /\ Write(r.tenant, r.tenant, r.key, r.origin) = <<202, id>>
           /\ r.origin # Root => /\ src < id /\ runs[src].tenant = r.tenant
                                  /\ r.origin[2] <= runs[src].rev
                                  /\ Write(r.tenant, r.tenant, r.key, Root) = <<409>>
=============================================================================
