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
end Durque.Isolation
