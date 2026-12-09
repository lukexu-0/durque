import Std

namespace Durque.Replay

-- Timeline compares signed ties from the seeded generator, then insertion order.
-- Sequence numbers must not wrap. The machine state includes the PRNG and queue;
-- firing a ticket includes any callbacks, cancellations and newly scheduled events.
structure Ticket where
  time : Nat
  phase : Nat
  tie : Int
  sequence : Nat
end Durque.Replay
