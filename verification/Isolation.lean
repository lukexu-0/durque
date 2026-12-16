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
end Durque.Isolation
