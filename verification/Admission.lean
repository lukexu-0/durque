import Std

namespace Durque.Admission

-- DispatchQueue.HEADS, next and settlePeers. A fixed eligible
-- head keeps its weight, cost and accumulated credit until served. Visits, not polls
-- or wall time, count: locks, changing eligibility and failed starts need not progress.
structure Head where
  deficit : Nat
  weight : Nat
  cost : Nat
  positive : 0 < weight
  bounded : cost ≤ 100

def Head.credit (h : Head) := if h.deficit = 0 then h.weight else h.deficit

def Head.need (h : Head) := (h.cost - h.credit + h.weight - 1) / h.weight

-- Reference recurrence: visit zero uses current credit; each miss earns one quantum.
def Head.visit (h : Head) : Nat → Nat
  | 0 => h.credit
  | n + 1 => h.visit n + h.weight

theorem jump (h : Head) (n : Nat) : h.visit n = h.credit + n * h.weight := by
  induction n with
  | zero => simp [Head.visit]
  | succ n ih => rw [Head.visit, ih, Nat.succ_mul, Nat.add_assoc]

theorem affordable (h : Head) (n : Nat) : h.cost ≤ h.visit n ↔ h.need ≤ n := by
  rw [jump, Head.need, ← Nat.le_mul_iff_le_left h.positive]
  omega

private theorem miss (h : Head) (n : Nat) : h.visit n < h.cost ↔ n < h.need := by
  rw [← Nat.not_le, affordable, Nat.not_le]

-- A skipped round must be empty for *every* eligible head. Strict comparison
-- before the winner and non-strict after it encode next's first-minimum tie.
theorem firstAffordable (pre : List Head) (w : Head) (post : List Head) (n : Nat) :
    ((∀ k < n, ∀ h ∈ pre ++ w :: post, h.visit k < h.cost) ∧
      (∀ h ∈ pre, h.visit n < h.cost) ∧ w.cost ≤ w.visit n) ↔
    (n = w.need ∧ (∀ h ∈ pre, n < h.need) ∧ (∀ h ∈ post, n ≤ h.need)) := by
  simp only [miss, affordable]
  constructor
  · rintro ⟨empty, before, funded⟩
    have minimal (h : Head) (mem : h ∈ pre ++ w :: post) : n ≤ h.need := by
      apply Nat.le_of_not_gt
      intro earlier
      exact Nat.lt_irrefl _ (empty h.need earlier h mem)
    exact ⟨Nat.le_antisymm (minimal w (by simp)) funded, before,
      fun h hm => minimal h (by simp [hm])⟩
  · rintro ⟨rfl, before, after⟩
    refine ⟨?_, before, Nat.le_refl _⟩
    intro k earlier h mem
    simp only [List.mem_append, List.mem_cons] at mem
    rcases mem with hm | rfl | hm
    · exact Nat.lt_trans earlier (before h hm)
    · exact earlier
    · exact Nat.lt_of_lt_of_le earlier (after h hm)

-- The jump debits the winner exactly (Nat subtraction cannot hide an overdraft).
-- Preceding heads instead get visit (n+1), later ones visit n, by jump above.
theorem exactDebit (h : Head) :
    h.credit + h.need * h.weight - h.cost + h.cost = h.visit h.need := by
  rw [← jump, Nat.sub_add_cancel ((affordable h _).mpr (Nat.le_refl _))]

theorem boundedService (h : Head) :
    h.need < 100 ∧ h.cost ≤ h.visit h.need ∧ (∀ k < h.need, h.visit k < h.cost) := by
  refine ⟨?_, (affordable h _).mpr (Nat.le_refl _), fun k hk => (miss h k).mpr hk⟩
  suffices h.need ≤ 99 by omega
  rw [← affordable, jump]
  have hw := h.positive
  have hc := h.bounded
  unfold Head.credit
  split <;> omega

-- One tenant, serialized at its row lock with a fresh live-attempt count.
-- Newest event first. Each physical attempt (including a hedge) consumes a slot;
-- retirement covers completion, failure or expiry once, not late duplicate reports.
structure Slots where
  live : Nat
  cap : Nat

inductive Event where
  | claim | renew | failedStart | retire | policy (cap : Nat)
  deriving DecidableEq

inductive Trace (start : Slots) : List Event → Slots → Prop where
  | init : Trace start [] start
  | claim {es s} : Trace start es s → s.live < s.cap →
      Trace start (.claim :: es) {s with live := s.live + 1}
  | renew {es s} : Trace start es s → 0 < s.live → Trace start (.renew :: es) s
  | rollback {es s} : Trace start es s → Trace start (.failedStart :: es) s
  | retire {es s} : Trace start es s → 0 < s.live →
      Trace start (.retire :: es) {s with live := s.live - 1}
  | policy {es s} (cap : Nat) : Trace start es s →
      Trace start (.policy cap :: es) {s with cap := cap}

-- Lowering the cap need not cancel leases. Even then the next successful claim
-- must fit the current cap, not merely a previously observed higher cap.
theorem claimFits {start es s} (t : Trace start (.claim :: es) s) : s.live ≤ s.cap := by
  cases t with | claim _ room => exact room

theorem slotLedger {start es s} (t : Trace start es s) :
    s.live + es.count .retire = start.live + es.count .claim ∧
    (s.live ≤ s.cap ∨ (s.cap = start.cap ∧ s.live ≤ start.live) ∨ .policy s.cap ∈ es) := by
  induction t <;> simp_all <;> grind

-- Dispatch.reserve / bucket reconfiguration, abstract exact fixed-point units.
-- One time tick earns oldRate units. Assumes integral scaled units at the selected
-- decimal precision and database times increasing in whole microseconds.
-- Charge zero for a policy update, one scaled token for a committed reservation.
theorem bucketBudget (balance oldCap newCap oldRate last now charge : Nat)
    (paid : charge ≤ min newCap (min oldCap (balance + (now - last) * oldRate))) :
    let next := min newCap (min oldCap (balance + (now - last) * oldRate)) - charge
    next + charge ≤ min newCap oldCap ∧
    next + charge ≤ balance + (max last now - last) * oldRate ∧
    (now ≤ last → next + charge ≤ balance) := by
  dsimp only
  rw [Nat.sub_add_cancel paid, show max last now - last = now - last by omega]
  refine ⟨by omega, by omega, ?_⟩
  intro back
  rw [Nat.sub_eq_zero_of_le back, Nat.zero_mul, Nat.add_zero]
  omega

#print axioms firstAffordable
#print axioms exactDebit
#print axioms boundedService
#print axioms claimFits
#print axioms slotLedger
#print axioms bucketBudget

end Durque.Admission
