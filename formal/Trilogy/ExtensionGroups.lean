/-!
# ExtensionGroups: the groups of a row no fact names

A `~` binding adds a row for each member of a dimension no fact names, NULL on
the fact's keys. A grain is minimized by the keys that imply the rest of it: a
flight's `id` implies its aircraft's model, so `id, mname` groups by `id`. That
holds where the key is present. On the added rows it is NULL, implies nothing,
and is one group of everything the select shows of them.

- `keyed_groups_agree`: where the key is present and implies the shown value,
  grouping by it is grouping by both, so adding the value splits no group.
- `absent_key_folds_members`: grouped by the key alone, two members no fact
  names count as one group of two, where the select shows one of each.
- `folded_group_repeats`: that group reads a member once per row, so its count
  is DISTINCT (`folded_distinct_count`).
- `shown_value_repeats_unshown_key`: paired on a key the select does not show,
  members sharing a shown value are two rows of one tuple.
- `sibling_without_rows_drops_group`: two aggregates of one grain, one of which
  never read the added rows, lose their group when paired on it.

Checked by `tests/discovery/test_star_extension_rows_laws.py`.
-/

namespace Trilogy
namespace ExtensionGroups

/-- The fact's key (NULL on an added row), the shown value, the member. -/
structure Row where
  key : Option Nat
  shown : Nat
  member : Nat
deriving DecidableEq

def byKey (rows : List Row) (k : Option Nat) : List Row :=
  rows.filter fun r => r.key = k

def byBoth (rows : List Row) (k : Option Nat) (v : Nat) : List Row :=
  rows.filter fun r => r.key = k ∧ r.shown = v

/-- A present key implies the shown value. -/
def Implies (f : Nat → Nat) (rows : List Row) : Prop :=
  ∀ r ∈ rows, ∀ k, r.key = some k → r.shown = f k

theorem keyed_groups_agree (f : Nat → Nat) (rows : List Row)
    (h : Implies f rows) (k : Nat) :
    byBoth rows (some k) (f k) = byKey rows (some k) := by
  apply List.filter_congr
  intro r hr
  by_cases hk : r.key = some k
  · simp [hk, h r hr k hk]
  · simp [hk]

/-- One flight's model, and two models no flight reaches. -/
def models : List Row := [⟨some 7, 1, 1⟩, ⟨none, 2, 2⟩, ⟨none, 3, 3⟩]

theorem absent_key_folds_members :
    (byKey models none).length = 2 ∧
      (byBoth models none 2).length = 1 ∧ (byBoth models none 3).length = 1 := by
  decide

def distinct (rows : List Row) : Nat := (rows.map (·.member)).eraseDups.length

/-- A model read once for each of its two aircraft no flight names. -/
def unflown : List Row := [⟨none, 2, 2⟩, ⟨none, 2, 2⟩, ⟨none, 3, 3⟩]

theorem folded_group_repeats : (byKey unflown none).length ≠ 2 := by decide

theorem folded_distinct_count : distinct (byKey unflown none) = 2 := by decide

/-- Two models no flight reaches, of one name. -/
def namesakes : List Row := [⟨none, 2, 2⟩, ⟨none, 2, 3⟩]

def output (r : Row) : Option Nat × Nat := (r.key, r.shown)

theorem shown_value_repeats_unshown_key :
    (namesakes.map output).length = 2 ∧
      (namesakes.map output).eraseDups.length = 1 := by
  decide

def groups (rows : List Row) : List (Option Nat) := (rows.map (·.key)).eraseDups

/-- An INNER join of two aggregates' groups, NULL paired with NULL. -/
def paired (a b : List Row) : List (Option Nat) :=
  (groups a).filter fun k => k ∈ groups b

theorem same_rows_pair_every_group (rows : List Row) :
    paired rows rows = groups rows := by
  simp [paired]

theorem sibling_without_rows_drops_group :
    none ∈ groups models ∧
      none ∉ paired models (models.filter (·.key.isSome)) := by
  decide

end ExtensionGroups
end Trilogy
