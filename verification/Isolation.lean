import Std

namespace Durque.Isolation

-- After authentication. UUIDs are opaque numbers. Newest committed revision first
-- per run; a fixed (UUID, revision) has one immutable public representation.
abbrev Tag := Nat × Nat
end Durque.Isolation
