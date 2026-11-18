import Std

namespace Durque.Fencing

/- One run/step/phase and workflow binding (scope). Assume immutable attempt identities,
   fresh sequence values (ranked in issue order), lock-serialized changes with a fresh
   view of siblings, and one SQL transaction for effects, receipts and state. We model
   committed DB effects, not handler calls or external I/O. Failed/aborted requests
   stutter. Ignore scheduling delays and allow any number of retry rounds. -/
structure Policy where
  scope : Nat
  speculative : Bool -- false also for compensation

structure Key where
  scope : Nat
  worker : Nat
  attempt : Nat
  fence : Nat
  hedge : Bool
  deriving DecidableEq

inductive Outcome where
  | success (output : Nat)
  | stopped -- cancellation or exhaustion
end Durque.Fencing
