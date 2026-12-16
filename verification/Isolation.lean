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
end Durque.Isolation
