import Std

namespace Durque.Orchestration

-- Planner.resolve sees direct inputs after applying earlier skips in topological order.
-- This is a waiting node in a forward pass; failures instead trigger compensation.
inductive Outcome where
  | pending | skipped | succeeded (route : Option String)

structure Edge where
  outcome : Outcome
  required : Option String

inductive Decision where
  | waiting | ready | skipped
end Durque.Orchestration
