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
=============================================================================
