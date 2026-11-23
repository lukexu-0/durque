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

private def scan : List Edge → Bool → Bool → Decision
  | [], live, ok => if live && ok then .ready else .skipped
  | ⟨.pending, _⟩ :: _, _, _ => .waiting
  | ⟨.skipped, req⟩ :: es, live, ok => scan es live (ok && req.isNone)
  | ⟨.succeeded route, req⟩ :: es, _, ok => scan es true (ok && (req.isNone || req == route))

def resolve (es : List Edge) := scan es es.isEmpty true

def Settled (es : List Edge) := ∀ e ∈ es, e.outcome ≠ .pending
def Live (es : List Edge) := ∃ e ∈ es, ∃ route, e.outcome = .succeeded route
def Matches (es : List Edge) :=
  ∀ e ∈ es, ∀ r, e.required = some r → e.outcome = .succeeded (some r)

private theorem scan_ready (es : List Edge) (live ok : Bool) :
    scan es live ok = .ready ↔
      Settled es ∧ (live = true ∨ Live es) ∧ ok = true ∧ Matches es := by
  induction es generalizing live ok with
  | nil => simp [scan, Settled, Live, Matches]
  | cons e es ih =>
    obtain ⟨outcome, req⟩ := e
    cases outcome <;> cases req <;>
      simp [scan, ih, Settled, Live, Matches, and_assoc] <;> grind

theorem ready_iff (es : List Edge) :
    resolve es = .ready ↔ Settled es ∧ (es = [] ∨ Live es) ∧ Matches es := by
  simp [resolve, scan_ready]

private theorem scan_waiting (es : List Edge) (live ok : Bool) :
    scan es live ok = .waiting ↔ ¬ Settled es := by
  induction es generalizing live ok with
  | nil => simp [scan, Settled]; split <;> simp
  | cons e es ih =>
    obtain ⟨outcome, req⟩ := e
    cases outcome <;> simp [scan, ih, Settled]

theorem waiting_iff (es : List Edge) : resolve es = .waiting ↔ ¬ Settled es :=
  scan_waiting es _ _

theorem skipped_iff (es : List Edge) :
    resolve es = .skipped ↔ Settled es ∧ ¬ ((es = [] ∨ Live es) ∧ Matches es) := by
  have r := ready_iff es
  have w := waiting_iff es
  cases h : resolve es <;> grind

-- Planner.compensate overwrites the candidate while traversing topological order.
-- Each round begins with no active/failed compensation. After successful settlement
-- that name is ineligible; retry attempts are not distinct logical compensations.
private def selectLast (order : List String) (p : String → Bool) (candidate : Option String) :=
  order.foldl (fun prev x => if p x then some x else prev) candidate

private theorem selection (order : List String) (p : String → Bool) (c : Option String) :
    selectLast order p c = (order.reverse.filter p).head?.or c := by
  induction order generalizing c with
  | nil => rfl
  | cons x xs ih =>
    change selectLast xs p (if p x then some x else c) = _
    cases h : p x <;> simp [ih, List.filter_append, List.head?_append, h]

def Unwinds (order : List String) (p : String → Bool) : List String → Prop
  | [] => selectLast order p none = none
  | x :: xs => selectLast order p none = some x ∧ Unwinds order (fun y => y != x && p y) xs

private theorem uniqueRemaining {order : List String} (unique : order.Nodup) (p : String → Bool) :
    (order.reverse.filter p).Nodup := by
  apply List.filter_sublist.nodup
  exact List.pairwise_reverse.mpr (unique.imp Ne.symm)

theorem unwind_iff {order : List String} (unique : order.Nodup) (p : String → Bool)
    (trace : List String) : Unwinds order p trace ↔ order.reverse.filter p = trace := by
  induction trace generalizing p with
  | nil => simp [Unwinds, selection]
  | cons x xs ih =>
    have distinct := uniqueRemaining unique p
    rw [Unwinds, selection, Option.or_none, ih, ← List.filter_filter]
    cases h : order.reverse.filter p with
    | nil => simp
    | cons y ys =>
      rw [h, List.nodup_cons] at distinct
      by_cases same : y = x
      · subst y
        have keep : ys.filter (fun z => z != x) = ys := by
          apply List.filter_eq_self.mpr
          intro z hz
          exact bne_iff_ne.mpr (fun eq => distinct.1 (eq ▸ hz))
        simp [keep]
      · simp [same]

structure StepView where
  succeeded : Bool
  attempt : Nat
  hasUndo : Bool

def eligible (snapshot : String → StepView) (name : String) : Bool :=
  let step := snapshot name
  step.succeeded && step.attempt > 0 && step.hasUndo

theorem compensate_once {order trace : List String} (unique : order.Nodup)
    (view : String → StepView) (runs : Unwinds order (eligible view) trace) :
    trace.Nodup ∧ ∀ x, x ∈ trace ↔ x ∈ order ∧ (view x).succeeded = true ∧
      (view x).attempt > 0 ∧ (view x).hasUndo = true := by
  rw [← (unwind_iff unique _ _).mp runs]
  exact ⟨uniqueRemaining unique _, by simp [eligible, and_assoc]⟩

-- Integration tests must check snapshot projection, DAG validation/order, skip
-- propagation and durable serialization/active guards, not proved for Java here.
#print axioms ready_iff
#print axioms waiting_iff
#print axioms skipped_iff
#print axioms unwind_iff
#print axioms compensate_once

end Durque.Orchestration
