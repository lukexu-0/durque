import Std

namespace Durque.Isolation

-- After authentication. UUIDs are opaque numbers. Newest committed revision first
-- per run; a fixed (UUID, revision) has one immutable public representation.
abbrev Tag := Nat × Nat

structure View where
  tag : Tag
  body : String

structure Row extends View where
  tenant : String
  internal : String  -- worker, failure, checkpoint and history detail

def target (id : Nat) (cut : Option Nat) (v : View) : Bool :=
  v.tag.1 == id && cut.all (· == v.tag.2)

def lookup (db : List Row) (tenant : String) (id : Nat) (cut : Option Nat) :=
  db.find? fun r => r.tenant == tenant && target id cut r.toView

inductive Reply where
  | missing
  | ok (view : View)
  | notModified (tag : Tag)

-- None selects current. The client may present any validator predicate, including
-- a wildcard or a tag learned under a different identity.
def get (db : List Row) (tenant : String) (id : Nat) (cut : Option Nat)
    (matchesTag : Tag → Bool) : Reply :=
  match (lookup db tenant id cut).map Row.toView with
  | none => .missing
  | some v => if matchesTag v.tag then .notModified v.tag else .ok v

def projection (tenant : String) (db : List Row) :=
  (db.filter fun r => r.tenant == tenant).map Row.toView

-- Filtering and projecting every row before the search gives the same visible
-- result as the scoped index probe, including for a missing historical cut.
private theorem factor (db : List Row) (tenant : String) (id : Nat) (cut : Option Nat) :
    (lookup db tenant id cut).map Row.toView = (projection tenant db).find? (target id cut) := by
  induction db with
  | nil => rfl
  | cons r rs ih =>
    unfold lookup projection at *
    by_cases h : r.tenant = tenant <;> cases e : target id cut r.toView <;> simp [h, e, ih]

-- Arbitrary inserts, edits and removals outside this tenant and changes to private
-- fields cannot affect status, validator or body. No bound on rows or principals.
theorem noninterference {a b : List Row} {tenant : String}
    (same : projection tenant a = projection tenant b) (id : Nat) (cut : Option Nat)
    (matchesTag : Tag → Bool) : get a tenant id cut matchesTag = get b tenant id cut matchesTag := by
  unfold get
  rw [factor, factor, same]

theorem notModified_iff (db : List Row) (tenant : String) (id : Nat) (cut : Option Nat)
    (matchesTag : Tag → Bool) (tag : Tag) :
    get db tenant id cut matchesTag = .notModified tag ↔
      matchesTag tag = true ∧ ∃ r ∈ db, r.tenant = tenant ∧ r.tag = tag ∧
        lookup db tenant id cut = some r := by
  cases h : lookup db tenant id cut with
  | none => simp [get, h]
  | some r =>
    have mem : r ∈ db := List.mem_of_find?_eq_some h
    have owned : r.tenant = tenant := by
      have hit := List.find?_some h
      simp at hit
      exact hit.1
    simp [get, h]
    split <;> grind

-- Keyset pagination over the ascending history index. Split at the last emitted
-- revision, not at the lookahead row. Following the Link yields exactly the suffix
-- on this snapshot, even with gaps or a cursor not present in the index.
theorem resume {history page rest : List Nat} {after last : Nat}
    (ordered : history.Pairwise (· < ·))
    (slice : history.filter (after < ·) = page ++ last :: rest) :
    after < last ∧ history.filter (last < ·) = rest := by
  have member : last ∈ history.filter (after < ·) := by rw [slice]; simp
  have step : after < last := of_decide_eq_true (List.mem_filter.mp member).2
  refine ⟨step, ?_⟩
  have sorted := ordered.filter (fun n => decide (after < n))
  rw [slice, List.pairwise_append, List.pairwise_cons] at sorted
  have left : page.filter (last < ·) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro n hn
    simpa using Nat.not_lt_of_ge (Nat.le_of_lt (sorted.2.2 n hn last (by simp)))
  have right : rest.filter (last < ·) = rest :=
    List.filter_eq_self.mpr fun n hn => decide_eq_true (sorted.2.1.1 n hn)
  have narrower : history.filter (last < ·) = (history.filter (after < ·)).filter (last < ·) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro n _
    by_cases h : last < n
    · simp [h, Nat.lt_trans step h]
    · simp [h]
  rw [narrower, slice, List.filter_append, left]
  simp [right]

#print axioms noninterference
#print axioms notModified_iff
#print axioms resume
end Durque.Isolation
