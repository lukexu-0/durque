import Std

namespace Durque.Recovery

-- The first revision contains all step names. Each atomic history header fixes a cut
-- through a chronological sequence of sparse changes on this immutable domain.
variable {Key Value : Type}
abbrev Snapshot (K V : Type) := K → V
abbrev Delta (K V : Type) := K → Option V

def applyDelta (s : Snapshot Key Value) (d : Delta Key Value) : Snapshot Key Value :=
  fun k => (d k).getD (s k)

-- Runs.view does an indexed backwards lookup per step, not a forward replay.
def newest (k : Key) : List (Delta Key Value) → Option Value
  | [] => none
  | d :: rest => (d k).or (newest k rest)

theorem seekAppend (k : Key) (xs ys : List (Delta Key Value)) :
    newest k (xs ++ ys) = (newest k xs).or (newest k ys) := by
  induction xs with
  | nil => rfl
  | cons d xs ih => simp only [List.cons_append, newest, ih]; cases d k <;> rfl

theorem seekEqualsReplay (k : Key) (log : List (Delta Key Value)) (s : Snapshot Key Value) :
    (newest k log.reverse).getD (s k) = log.foldl applyDelta s k := by
  induction log generalizing s with
  | nil => rfl
  | cons d log ih =>
    rw [List.reverse_cons, seekAppend, List.foldl_cons, ← ih]
    simp only [newest, applyDelta]
    cases newest k log.reverse <;> cases d k <;> rfl

-- A second READ COMMITTED statement may observe arbitrary newer revisions. The
-- saved header revision must cap each probe, including when forking at that cut.
theorem noFutureLeaks (k : Key) (past future : List (Delta Key Value)) (s : Snapshot Key Value) :
    (newest k ((past ++ future).take past.length).reverse).getD (s k) =
      past.foldl applyDelta s k := by
  rw [List.take_left, seekEqualsReplay]

-- The fork copies only forward receipts with revision at most the selected cut;
-- they become revision 1. This law also covers chains of forks, not just one fork.
structure Receipt where
  token : Key
  rev : Nat
  undo : Bool

def inheritAt (cut : Nat) (rs : List (Receipt (Key := Key))) :=
  (rs.filter fun r => !r.undo && r.rev ≤ cut).map fun r => {r with rev := 1}

theorem forkExactly (k : Key) (cut : Nat) (rs : List (Receipt (Key := Key))) :
    ⟨k, 1, false⟩ ∈ inheritAt cut rs ↔ ∃ n ≤ cut, (⟨k, n, false⟩ : Receipt) ∈ rs := by
  rw [inheritAt, List.mem_map]
  constructor
  · rintro ⟨⟨token, n, u⟩, hp, he⟩
    rw [List.mem_filter] at hp
    simp at he hp
    rcases he with ⟨rfl, rfl⟩
    exact ⟨n, hp.2.2, hp.1⟩
  · rintro ⟨n, le, mem⟩
    exact ⟨⟨k, n, false⟩, by simp [mem, le], rfl⟩

theorem nestedFork (rs : List (Receipt (Key := Key))) (cut later : Nat) (positive : 0 < later) :
    inheritAt later (inheritAt cut rs) = inheritAt cut rs := by
  induction rs with
  | nil => rfl
  | cons r rs ih =>
    unfold inheritAt at *
    have h : 1 ≤ later := positive
    cases r with
    | mk k n u =>
      cases u <;> by_cases hn : n ≤ cut <;> simp_all

#print axioms seekEqualsReplay
#print axioms noFutureLeaks
#print axioms forkExactly
#print axioms nestedFork
end Durque.Recovery
