import Trilogy.Rollup

/-!
# The population a WHERE keeps, and the rows a select returns

A WHERE decides the population: the rows the select's aggregates read. It does
not decide the result rows; HAVING filters those. A select's result rows come
from what it selects:

- with no aggregate, the projection of the population (`select 1` over no
  kept rows is no row);
- with a global aggregate, exactly one row, whatever the population holds
  (`select count(x)` over none is `(0,)`);
- with keys, one row per group the population holds.

A value that reads no population (a literal, a stored `<*>` property, a `by *`
total over a table read before the WHERE) is filled into whatever row the
aggregates establish. It never establishes one itself.

The four invariants:

1. Storage independence (`storage_independence`): how a population-free value
   is sourced does not change any result.
2. Lossless selection (`padded_never_empty`, `padded_keys_are_kept`): a global
   aggregate beside keys keeps its row, NULL-keyed when no key was kept.
3. Aggregate totality (`aggregate_totality`, `empty_input_is_not_empty_output`):
   a global aggregate is one row over an empty population.
4. Scalar availability (`scalar_availability`): that row carries every
   population-free value, whatever the WHERE kept.

`constant_needs_rows` is the other side of 3 and 4: with no aggregate, a
constant alone is no row over no population.

Keys over an empty population: `keyed_empty` (option (a): one row per group
held, so none) and `keyedB` (option (b): one NULL-keyed row when none is
held). `keyedB_conflates_empty_with_null_group` shows that (b) renders an
empty population and a population of one NULL key the same, and
`keyed_tells_empty_from_null_group` that (a) does not.

`having_filters_results`: a HAVING's rows all satisfy it, a WHERE's need not
(`where_admits_unsatisfying_value`: `where fun > 50 select fun, count(fun)` is
`(47, 0)`).

`none` is NULL.
-/

namespace Trilogy
namespace Population

open Rollup (sqlSum sqlCount coalesce0)

variable {α κ : Type}

/-- The population: the rows the WHERE keeps. -/
def kept (w : α → Bool) (rows : List α) : List α := rows.filter w

/-- A value that reads no population, however it is sourced. -/
inductive Scalar where
  | literal (v : Option Int)
  | stored (v : Option Int)
  /-- an aggregate over its own table, read before any WHERE -/
  | total (agg : List (Option Int) → Option Int) (table : List (Option Int))

def Scalar.value : Scalar → Option Int
  | .literal v => v
  | .stored v => v
  | .total agg t => agg t

/-- A select with no keys. Its aggregates read the population; its scalars are
filled in beside them. With no aggregate it is a projection of the population,
deduplicated to one row. -/
def keyless (aggs : List (List α → Option Int)) (scalars : List (Scalar))
    (w : α → Bool) (rows : List α) : List (List (Option Int)) :=
  if aggs.isEmpty then
    if (kept w rows).isEmpty then [] else [scalars.map Scalar.value]
  else [aggs.map (· (kept w rows)) ++ scalars.map Scalar.value]

/-- **Aggregate totality**: a global aggregate is one row, whatever the WHERE
kept. -/
theorem aggregate_totality (aggs : List (List α → Option Int)) (s : List (Scalar))
    (w : α → Bool) (rows : List α) (h : aggs ≠ []) :
    (keyless aggs s w rows).length = 1 := by
  cases aggs with
  | nil => exact absurd rfl h
  | cons _ _ => simp [keyless]

/-- An empty population is not an empty result: the aggregate reports on it. -/
theorem empty_input_is_not_empty_output (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) (h : aggs ≠ []) :
    kept w rows = [] → keyless aggs s w rows ≠ [] := by
  intro _ e
  have := aggregate_totality aggs s w rows h
  rw [e] at this
  exact absurd this (by decide)

/-- With no aggregate, a value alone establishes no row over no population. -/
theorem constant_needs_rows (s : List (Scalar)) (w : α → Bool) (rows : List α)
    (h : kept w rows = []) : keyless [] s w rows = [] := by
  simp [keyless, h]

/-- **Storage independence**: the result reads only a scalar's value, never how
it is sourced. -/
theorem storage_independence (aggs : List (List α → Option Int))
    (s₁ s₂ : List (Scalar)) (w : α → Bool) (rows : List α)
    (h : s₁.map Scalar.value = s₂.map Scalar.value) :
    keyless aggs s₁ w rows = keyless aggs s₂ w rows := by
  simp only [keyless, h]

/-- **Scalar availability**: beside an aggregate, the row carries every scalar's
value, whatever the WHERE kept. -/
theorem scalar_availability (aggs : List (List α → Option Int)) (s : List (Scalar))
    (w : α → Bool) (rows : List α) (h : aggs ≠ []) :
    (keyless aggs s w rows).map (·.drop aggs.length) = [s.map Scalar.value] := by
  cases aggs with
  | nil => exact absurd rfl h
  | cons a as =>
    simp only [keyless, List.isEmpty_cons, Bool.false_eq_true, ↓reduceIte, List.map_cons,
      List.map_nil, List.cons.injEq, and_true]
    exact List.drop_left' (by simp)

/-- The groups a population holds. -/
def groupKeys [DecidableEq κ] (key : α → κ) (rows : List α) : List κ :=
  (rows.map key).foldr (fun k acc => if k ∈ acc then acc else k :: acc) []

/-- Option (a): a keyed select is one row per group the population holds. -/
def keyed [DecidableEq κ] (key : α → κ) (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) :
    List (κ × List (Option Int)) :=
  (groupKeys key (kept w rows)).map fun k =>
    (k, aggs.map (· ((kept w rows).filter (fun r => decide (key r = k))))
      ++ s.map Scalar.value)

theorem keyed_rows_are_groups [DecidableEq κ] (key : α → κ)
    (aggs : List (List α → Option Int)) (s : List (Scalar)) (w : α → Bool)
    (rows : List α) :
    (keyed key aggs s w rows).map Prod.fst = groupKeys key (kept w rows) := by
  simp only [keyed, List.map_map]
  exact List.map_id' _ ▸ rfl

theorem keyed_empty [DecidableEq κ] (key : α → κ) (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) (h : kept w rows = []) :
    keyed key aggs s w rows = [] := by
  simp [keyed, groupKeys, h]

/-- Option (b): a keyed select with no group held is one NULL-keyed row of its
aggregates over nothing. -/
def keyedB [DecidableEq κ] (key : α → κ) (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) :
    List (Option κ × List (Option Int)) :=
  match keyed key aggs s w rows with
  | [] => [(none, aggs.map (· []) ++ s.map Scalar.value)]
  | out => out.map fun (k, v) => (some k, v)

/-- **Lossless selection**: keys beside a global aggregate (`select tree_id,
count(tree_id) by *`). Each kept row carries the total; with none kept, the
total is one row with a NULL key. -/
def padded (key : α → κ) (aggs : List (List α → Option Int)) (s : List (Scalar))
    (w : α → Bool) (rows : List α) : List (Option κ × List (Option Int)) :=
  let total := aggs.map (· (kept w rows)) ++ s.map Scalar.value
  match kept w rows with
  | [] => [(none, total)]
  | ks => ks.map fun r => (some (key r), total)

theorem padded_never_empty (key : α → κ) (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) :
    padded key aggs s w rows ≠ [] := by
  unfold padded
  split <;> simp_all

/-- A padded row's key is NULL or a kept row's: padding invents no key. -/
theorem padded_keys_are_kept (key : α → κ) (aggs : List (List α → Option Int))
    (s : List (Scalar)) (w : α → Bool) (rows : List α) (k : κ)
    (h : (some k) ∈ (padded key aggs s w rows).map Prod.fst) :
    ∃ r ∈ kept w rows, key r = k := by
  unfold padded at h
  generalize kept w rows = ks at h ⊢
  cases ks with
  | nil => simp at h
  | cons r rs =>
    simp only [List.map_map, List.mem_map, Function.comp_apply, Option.some.injEq] at h
    obtain ⟨r', hr, e⟩ := h
    exact ⟨r', hr, e⟩

/-- HAVING filters the result rows. -/
def having (p : β → Bool) (out : List β) : List β := out.filter p

theorem having_filters_results (p : β → Bool) (out : List β) :
    ∀ r ∈ having p out, p r = true := by
  intro r hr
  exact (List.mem_filter.mp hr).2

/-! ## The cases with `where false`, over `x` values `[1, 2]` -/

def xs : List (Option Int) := [some 1, some 2]
def never : Option Int → Bool := fun _ => false
def cnt : List (Option Int) → Option Int := fun s => some (sqlCount s)

/-- `select 1` is no row. -/
example : keyless [] [.literal (some 1)] never xs = [] := by decide

/-- `select count(x)` is `(0,)`. -/
example : keyless [cnt] [] never xs = [[some 0]] := by decide

/-- `select count(x), 1` is `(0, 1)`. -/
example : keyless [cnt] [.literal (some 1)] never xs = [[some 0, some 1]] := by decide

/-- `select count(x) + 1` is `(1,)`. -/
example : keyless [fun s => some (sqlCount s + 1)] [] never xs = [[some 1]] := by decide

/-- `select coalesce(sum(x), 0)` is `(0,)`. -/
example : keyless [fun s => some (coalesce0 (sqlSum s))] [] never xs = [[some 0]] := by
  decide

/-- `select x, count(x) by *` is `(NULL, 0)`. -/
example : padded id [cnt] [] never xs = [(none, [some 0])] := by decide

/-- `select x, count(x)`, under (a): no row. -/
example : keyed id [cnt] [] never xs = [] := by decide

/-- `select x, count(x)`, under (b): `(NULL, 0)`. -/
example : keyedB id [cnt] [] never xs = [(none, [some 0])] := by decide

/-! ## A population-free value excluded from the count it sits beside -/

/-- `where fun > 50 select fun, count(fun)` with `fun = 47`, over three trees:
the population is empty, the count is 0, and `fun` is still 47, a row the
WHERE's predicate does not hold of. -/
def funRows : List Unit := [(), (), ()]
def funAbove : Unit → Bool := fun _ => decide ((47 : Int) > 50)
def countFun : List Unit → Option Int := fun s => some (sqlCount (s.map fun _ => some 47))

theorem where_admits_unsatisfying_value :
    keyless [countFun] [.stored (some 47)] funAbove funRows = [[some 0, some 47]] := by
  decide

/-- The same whether `fun` is a literal, stored, or a total over its own
table. -/
theorem fun_storage_independent :
    keyless [countFun] [.literal (some 47)] funAbove funRows
      = keyless [countFun] [.stored (some 47)] funAbove funRows
    ∧ keyless [countFun] [.total (fun t => t.head?.join) [some 47]] funAbove funRows
      = keyless [countFun] [.stored (some 47)] funAbove funRows :=
  ⟨storage_independence _ _ _ _ _ rfl, storage_independence _ _ _ _ _ rfl⟩

/-- `having fun > 50` drops that row. -/
example : having (fun r => decide (r.getLast? = some (some 47)) && decide ((47 : Int) > 50))
    (keyless [countFun] [.stored (some 47)] funAbove funRows) = [] := by decide

/-! ## Empty grouping versus a NULL group

SQL renders both a padded key and a NULL key as NULL (`Option.join`). Under
(b) an empty population and a population of one tree with a NULL `x` return
the same rows; under (a) they differ. -/

def rendered (out : List (Option (Option Int) × List (Option Int))) :
    List (Option Int × List (Option Int)) :=
  out.map fun (k, v) => (k.join, v)

theorem keyedB_conflates_empty_with_null_group :
    rendered (keyedB id [cnt] [] (fun _ => true) [])
      = rendered (keyedB id [cnt] [] (fun _ => true) [none]) := by
  decide

theorem keyed_tells_empty_from_null_group :
    keyed id [cnt] [] (fun _ => true) ([] : List (Option Int))
      ≠ keyed id [cnt] [] (fun _ => true) [none] := by
  decide

end Population
end Trilogy
