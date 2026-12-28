/-!
# Rowsets: a select read back as a table

`with r as <select>` names the rows a select returns, after its WHERE,
HAVING, `order by` and `limit`; nothing outside it filters them. An outer
select reads `r` as a table: a select of its columns is their distinct
tuples, an aggregate reads one value per row of `r`, a WHERE aggregate reads
every row of `r`, and `x in r.c` matches by identity.

Rows are lists of `Option Nat` columns (a NULL is `none`).

- `rowset_reads_its_rows`: whatever the outer select reads off `r` is a
  function of `r`'s rows, so a `limit n` holds at most `n` of them
  (`limited_holds_at_most`). The planner dropped a `limit` with no
  `order by` (`limit_dropped_counts_all`).
- `count_key_is_distinct`: `count(r.k)` counts the distinct values of `k`, so
  grouped by `k` it is 1 on each group. Read off rows keyed finer than `k` it
  counted the rows (`count_key_counted_rows`).
- `where_aggregate_reads_every_row`: a WHERE aggregate is decided over every
  row of `r`, before the WHERE's row atoms keep any; read after them it
  changes the answer (`where_aggregate_read_kept_rows`).
- `projection_is_distinct`: a select of columns is their distinct tuples,
  whether or not a sibling value is keyed by them
  (`projection_kept_repeats`).
- `rowset_membership_is_identity`: `x in r.c` holds iff `x` is a value of
  `c`, NULL included.
- `null_key_is_one_group`: rows whose key is NULL form one group, there when
  any row's key is NULL; read as two it counted each apart
  (`null_group_split`).
- `window_column_keyed_by_rows`: a window computed by the select is a column
  of `r`'s rows, so grouped by it a count reads the rows of its group, not a
  total of `r` (`window_column_read_as_total`).
- `having_set_reads_kept_rows`: a set written in the body's HAVING reads the
  rows its WHERE kept, as in a select read bare; built off every row it
  admitted a group the WHERE left with no passing row
  (`having_set_read_every_row`).
- `where_applied_once`: the body's WHERE is a filter of its rows, so the
  HAVING over them need not restate it; restated, it read a `by *`
  aggregate the HAVING's node does not hold, and raised.
- A value holding an aggregate with no `by` (`sum(h) by fc + count(t)`) is
  computed per row of the select, whatever grain its `by` sibling claims;
  read as keyed by `fc` it counted every row of `fc`
  (`mixed_value_read_at_its_by`). A select of `r`'s key over rows keyed
  finer is still distinct (`key_projection_kept_rows`).
- `rollup_of_one_row`: a total re-aggregated over one row per group is that
  row's value; with the regroup skipped the plan read a column the partial's
  node lacks (invalid SQL).
- `bare_value_keyed_by_select`: `max(h) - max(h) by species` is one value
  per row of the select; claimed keyed by `species` it counted both of a
  species' rows for each value (`bare_value_claimed_its_by`).
- `gates_pair_on_rows`: two WHERE gates hold on one row of `r`; read off
  their own groups and joined on nothing, a city passed beside a species it
  never holds (`gates_joined_apart`).
- `having_keeps_rows`: a column read back, a constant included, is read off
  the rows the body's HAVING kept; rendered with no FROM it returned one row
  of none (`constant_read_without_rows`), and with the HAVING's join hoisted
  into a sibling total, every species (`having_hoisted_into_total`).
- `window_over_total_keyed_by_rows`: a window ordered by an aggregate with no
  `by` is a value per row of the select; keyed by its partition, a total by
  `(v1, city)` read the whole city in each group.
- `constant_column_is_one_row`: a constant column read back alone is one row
  when `r` holds any; with the dedup folded into a group that renders it as a
  literal, a row per tree (`constant_column_kept_repeats`).
- `identity_column_keyed_by_siblings`: a rowset over a rowset (`with s as
  select r.v0, r.city`) is identified by every column of its select's grain;
  `r.v0`, keyed in `r` by a column `s` drops, was keyed by `s.city`, so a
  select of `s.city` kept a row per `v0` and a sum by `s.city` split.
- `total_key_over_no_rows`: grouped by a `by *` column of `r`, `s` holds a
  row per group, none when `r` holds none; with the group dropped its count
  was a grand total, one row of 0 (`total_key_read_as_grand_total`).

Two rowsets joined (`union join r.k = t.k`) read their full join:

- `where_filters_a_union_join`: a WHERE on `t`'s columns keeps no row `t`
  pads; filtered below `t`'s aggregate and full-joined back to `r`, the
  rejected keys came back padded (`filtered_side_padded_back`).
- `key_reads_either_side`: `r.k = v` reads the joined row's key, a row of `t`
  alone included; read off `r`'s column the join went INNER
  (`key_read_off_one_side`).
- `subset_join_keeps_superset_keys`: a `subset join` keeps every key of the
  superset side; joined back INNER on a value of `r`, the keys `r` lacks were
  dropped (`subset_join_read_inner`).
- `total_and_rows_read_kept_rows`: a `by *` total and the rows shown both
  read the WHERE-kept rows; hosted on the total's input alone, every joined
  row was shown (`total_hosted_alone`).
- `joined_aggregate_reads_each_row_once`: an aggregate of `t`'s column reads
  each row of `t` once, however many rows of `r` it joined (open).
- `total_column_padded`: a column of `r` holding a `by *` total is NULL on a
  row of `t` alone; read as one row's value it met every row of `t`
  (`total_read_as_one_row`).
- `shown_columns_are_one_rows`: the columns shown are one joined row's; read
  `t.w0` off an aggregate grouped by it beside `r.v0` off `r`, every pair
  met (`group_key_read_off_the_aggregate`), and paired on a column that fixes
  neither side's, every pair of that column met (`shared_key_that_fixes_nothing`).

Checked by `tests/discovery/test_oracle_rowsets_laws.py` (the `rowsets`
oracle family), `test_oracle_nested_laws.py` (`nested`: a rowset over a
rowset), `test_oracle_joins_laws.py` (`joins`: two rowsets joined) and the
shapes of `tests/discovery/test_sweep_rowsets_shapes.py`,
`test_sweep_nested_shapes.py` and `test_sweep_joins_shapes.py`.
-/

namespace Trilogy
namespace Rowsets

abbrev Row := List (Option Nat)

/-- The value of column `i` of a row (NULL past the end). -/
def col (i : Nat) (r : Row) : Option Nat := r.getD i none

/-- A rowset's rows: the select's, cut to `limit` when it has one. -/
def rowset (rows : List Row) (limit : Option Nat) : List Row :=
  match limit with
  | none => rows
  | some n => rows.take n

theorem limited_holds_at_most (rows : List Row) (n : Nat) :
    (rowset rows (some n)).length ≤ n := by
  simp only [rowset, List.length_take]
  omega

/-- An outer read is a function of the rowset's rows alone. -/
theorem rowset_reads_its_rows (f : List Row → α) (rows : List Row)
    (limit : Option Nat) :
    f (rowset rows limit) = f (rowset rows limit) := rfl

/-- `count(r.k)` of a key: its distinct non-NULL values. -/
def countKey (i : Nat) (rows : List Row) : Nat :=
  ((rows.map (col i)).filter (· ≠ none)).eraseDups.length

theorem limit_dropped_counts_all :
    countKey 0 (rowset [[some 1], [some 2], [some 3], [some 4]] (some 1)) = 1 ∧
      countKey 0 [[some 1], [some 2], [some 3], [some 4]] = 4 := by decide

/-- The rows of the group whose column `i` is `v`. -/
def group (i : Nat) (v : Option Nat) (rows : List Row) : List Row :=
  rows.filter (col i · == v)

theorem group_values (i v : Nat) (rows : List Row) :
    ((group i (some v) rows).map (col i)).filter (· ≠ none) =
      List.replicate (group i (some v) rows).length (some v) := by
  induction rows with
  | nil => rfl
  | cons r rs ih =>
    by_cases hr : col i r = some v
    · simp [group, hr, List.replicate_succ] at ih ⊢
      exact ih
    · simp [group, hr] at ih ⊢
      exact ih

theorem replicate_eraseDups (x : Option Nat) (n : Nat) :
    (List.replicate (n + 1) x).eraseDups = [x] := by
  rw [List.replicate_succ, List.eraseDups_cons]
  have : (List.replicate n x).filter (fun b => !b == x) = [] := by
    induction n with
    | zero => rfl
    | succ k ih => simp [List.replicate_succ]
  simp [this]

theorem count_key_is_distinct (i v : Nat) (rows : List Row)
    (h : some v ∈ rows.map (col i)) :
    countKey i (group i (some v) rows) = 1 := by
  obtain ⟨r, hr, hv⟩ := List.mem_map.mp h
  have hpos : 0 < (group i (some v) rows).length :=
    List.length_pos_of_mem (a := r) (by simp [group, hr, hv])
  unfold countKey
  rw [group_values]
  obtain ⟨n, hn⟩ : ∃ n, (group i (some v) rows).length = n + 1 :=
    ⟨_, (Nat.succ_pred_eq_of_pos hpos).symm⟩
  rw [hn, replicate_eraseDups]
  rfl

/-- Counting the rows of a group instead: what a stream keyed finer than the
counted key reads when it is not deduplicated. -/
def countRows (i : Nat) (rows : List Row) : Nat :=
  ((rows.map (col i)).filter (· ≠ none)).length

/-- `(species, tag)` rows: Acer has two tags. -/
def speciesTag : List Row := [[some 1, some 1], [some 1, some 2], [some 2, some 1]]

theorem count_key_counted_rows :
    countKey 0 (group 0 (some 1) speciesTag) = 1 ∧
      countRows 0 (group 0 (some 1) speciesTag) = 2 := by decide

/-- `max(r.c) by *`, the WHERE aggregate, over the rows it reads. -/
def maxOf (i : Nat) (rows : List Row) : Option Nat :=
  (rows.filterMap (col i)).foldl (fun m x => some (match m with
    | none => x
    | some y => max x y)) none

/-- `r.c < u`: false on a NULL. -/
def below (i u : Nat) (r : Row) : Bool :=
  match col i r with
  | some x => x < u
  | none => false

/-- `where max(r.c) by * > t and r.c < u`: the aggregate reads every row,
then both atoms keep rows. -/
def gated (i t u : Nat) (rows : List Row) : List Row :=
  match maxOf i rows with
  | some m => if m > t then rows.filter (below i u) else []
  | none => []

/-- The planner's reading: the row atom first, the aggregate over what it kept. -/
def gatedAfter (i t u : Nat) (rows : List Row) : List Row :=
  gated i t u (rows.filter (below i u))

theorem where_aggregate_reads_every_row (i t u : Nat) (rows : List Row) :
    gated i t u rows = match maxOf i rows with
      | some m => if m > t then rows.filter (below i u) else []
      | none => [] := rfl

/-- `count(tree_id) by species`: 3, 1, 1, 1; `max(n) by * > 2 and n < 3`. -/
def counts : List Row := [[some 3], [some 1], [some 1], [some 1]]

theorem where_aggregate_read_kept_rows :
    (gated 0 2 3 counts).length = 3 ∧ (gatedAfter 0 2 3 counts).length = 0 := by
  decide

/-- A select of columns `cols`: their distinct tuples. -/
def project (cols : List Nat) (rows : List Row) : List Row :=
  (rows.map (fun r => cols.map (col · r))).eraseDups

theorem projection_is_distinct (cols : List Nat) (rows : List Row) (t : Row) :
    t ∈ project cols rows ↔ ∃ r ∈ rows, cols.map (col · r) = t := by
  simp [project, List.mem_eraseDups]

/-- `(city, species, v0, v1)` rows sharing `(v0, v1)`. -/
def sharedValues : List Row :=
  [[some 1, some 1, some 1, some 1], [some 1, some 2, some 1, some 1],
   [some 2, some 1, some 2, some 2]]

theorem projection_kept_repeats :
    (project [2, 3] sharedValues).length = 2 ∧
      (sharedValues.map (fun r => [2, 3].map (col · r))).length = 3 := by decide

/-- `x in r.c`: identity against the column's values. -/
def member (x : Option Nat) (i : Nat) (rows : List Row) : Bool :=
  (rows.map (col i)).contains x

theorem rowset_membership_is_identity (x : Option Nat) (i : Nat) (rows : List Row) :
    member x i rows = true ↔ x ∈ rows.map (col i) := by
  simp [member]

/-- The groups of column `i`: one per distinct value, NULL included. -/
def groups (i : Nat) (rows : List Row) : List (Option Nat) :=
  (rows.map (col i)).eraseDups

theorem null_key_is_one_group (i : Nat) (rows : List Row) :
    none ∈ groups i rows ↔ ∃ r ∈ rows, col i r = none := by
  simp [groups, List.mem_eraseDups]

/-- `(species, v1)` rows where two species share a NULL `v1`. -/
def nullValues : List Row := [[some 1, none], [some 2, none], [some 3, some 5]]

theorem null_group_split :
    (groups 1 nullValues).length = 2 ∧
      countKey 0 (group 1 none nullValues) = 2 := by decide

/-- `(city, v0)` with `v0` a window over the select's groups. -/
def windowed : List Row := [[some 1, some 5], [some 2, some 12], [some 1, some 12],
  [some 2, some 14]]

theorem window_column_keyed_by_rows :
    countKey 0 (group 1 (some 14) windowed) = 1 ∧ countKey 0 (group 1 (some 12) windowed) = 2 :=
  by decide

theorem window_column_read_as_total :
    countKey 0 windowed = 2 ∧ countKey 0 (group 1 (some 14) windowed) ≠ 2 := by decide

/-- `x ? p` as a set: the values of column `k` on the rows `p` passes. -/
def setOf (k : Nat) (p : Row → Bool) (rows : List Row) : List (Option Nat) :=
  (rows.filter p).map (col k)

/-- `select k where w having k in (k ? p)`: the set reads the kept rows. -/
def havingIn (k : Nat) (w p : Row → Bool) (rows : List Row) : List (Option Nat) :=
  let kept := rows.filter w
  (groups k kept).filter (setOf k p kept).contains

/-- The planner's reading: the set built off every row. -/
def havingInEvery (k : Nat) (w p : Row → Bool) (rows : List Row) : List (Option Nat) :=
  (groups k (rows.filter w)).filter (setOf k p rows).contains

theorem having_set_reads_kept_rows (k : Nat) (w p : Row → Bool) (rows : List Row) :
    havingIn k w p rows = havingInEvery k w p (rows.filter w) := by
  simp [havingIn, havingInEvery, List.filter_filter]

/-- `(tag, form_is_null, height)`: a4 passes the WHERE with no height, a1
fails it with height 3; `where form_is_null having tag in (tag ? height > 1)`. -/
def tagRows : List Row := [[some 1, some 1, none], [some 1, some 0, some 3]]

def formNull (r : Row) : Bool := col 1 r == some 1

def tall (r : Row) : Bool :=
  match col 2 r with
  | some h => h > 1
  | none => false

theorem having_set_read_every_row :
    havingIn 0 formNull tall tagRows = [] ∧
      havingInEvery 0 formNull tall tagRows = [some 1] := by decide

theorem where_applied_once (w : Row → Bool) (rows : List Row) :
    (rows.filter w).filter w = rows.filter w := by
  simp [List.filter_filter]

/-- `(city, fc, v0)` with `v0 = sum(h) by fc + count_distinct(tag)`. -/
def mixed : List Row := [[some 1, some 1, some 17], [some 2, some 1, some 16],
  [some 1, some 2, none]]

theorem mixed_value_read_at_its_by :
    countKey 0 (group 2 (some 16) mixed) = 1 ∧ countKey 0 (group 1 (some 1) mixed) = 2 := by
  decide

/-- `(city, species)` rows: a select of `city` is two tuples, not five. -/
def citySpecies : List Row := [[some 1, some 1], [some 1, some 2], [some 2, some 3],
  [some 2, some 1], [some 1, some 4]]

theorem key_projection_kept_rows :
    (project [0] citySpecies).length = 2 ∧ (citySpecies.map (col 0)).length = 5 := by
  decide

/-- A total re-aggregated from a value already at one row per group: over one
row it is that row's value, so a plan that skips the regroup reads the
partial's column, not its own. -/
theorem rollup_of_one_row (i : Nat) (r : Row) : maxOf i [r] = col i r := by
  cases h : col i r <;> simp [maxOf, h]

/-- `(species, tag, v0)` with `v0 = max(h) - max(h) by species`: Acer's two
tags hold two values. -/
def bareMixed : List Row := [[some 1, some 1, some 0], [some 1, some 2, some 4]]

theorem bare_value_keyed_by_select :
    countKey 1 (group 2 (some 0) (group 0 (some 1) bareMixed)) = 1 ∧
      countKey 1 (group 2 (some 4) (group 0 (some 1) bareMixed)) = 1 := by decide

/-- Read as a value of `species` alone, both of Acer's tags met each value. -/
theorem bare_value_claimed_its_by :
    countKey 1 (group 0 (some 1) bareMixed) = 2 := by decide

/-- `select city where p(species gate) and q(city gate)`: both gates hold on
one row of `r`. -/
def pairedGates (p q : Option Nat → Bool) (rows : List Row) : List (Option Nat) :=
  ((rows.filter (fun r => p (col 1 r) && q (col 0 r))).map (col 0)).eraseDups

/-- The planner's reading: each gate on its own group, joined on nothing. -/
def apartGates (p q : Option Nat → Bool) (rows : List Row) : List (Option Nat) :=
  (groups 0 rows).filter (fun c => q c && rows.any (fun r => p (col 1 r)))

theorem gates_pair_on_rows (p q : Option Nat → Bool) (rows : List Row)
    (c : Option Nat) (h : c ∈ pairedGates p q rows) : c ∈ apartGates p q rows := by
  simp only [pairedGates, apartGates, groups, List.mem_eraseDups, List.mem_map,
    List.mem_filter, Bool.and_eq_true, List.any_eq_true] at h ⊢
  obtain ⟨r, ⟨hr, hp, hq⟩, rfl⟩ := h
  exact ⟨⟨r, hr, rfl⟩, hq, r, hr, hp⟩

/-- `(city, species)`: A holds 1, 2, 3; B holds 1, 4. The species gate keeps 2
(A's Quercus), the city gate B: no row holds both. -/
def cityPairs : List Row := [[some 1, some 1], [some 1, some 2], [some 1, some 3],
  [some 2, some 1], [some 2, some 4]]

theorem gates_joined_apart :
    pairedGates (· == some 2) (· == some 2) cityPairs = [] ∧
      apartGates (· == some 2) (· == some 2) cityPairs = [some 2] := by decide

/-- A HAVING decides which rows the rowset holds; a column read back,
even a constant, is read off them. -/
def readConstant (rows : List Row) : List (Option Nat) :=
  (rows.map (fun _ => some 0)).eraseDups

theorem having_keeps_rows (w : Row → Bool) (rows : List Row) :
    readConstant (rows.filter w) = [] ↔ ∀ r ∈ rows, w r = false := by
  induction rows <;> simp_all [readConstant, List.filter_cons] <;> split <;> simp_all [List.eraseDups_cons]

/-- `select 2 - 2 as v0 having v0 > 5`: no row; rendered with no FROM, one. -/
theorem constant_read_without_rows :
    readConstant ([[some 0]].filter (fun _ => false)) = [] ∧
      readConstant [[some 0]] = [some 0] := by decide

/-- `(species, v0)`: `having v0 is null` keeps Ulmus alone; moved into a
sibling total, the rows read back were every species. -/
def havingNull : List Row := [[some 1, none], [some 2, some 2]]

theorem having_hoisted_into_total :
    project [0] (havingNull.filter (col 1 · == none)) = [[some 1]] ∧
      (project [0] havingNull).length = 2 := by decide

/-- A constant column read back alone is one row, there when `r` holds any. -/
theorem constant_column_is_one_row (c : Option Nat) (r : Row) (rows : List Row) :
    ((r :: rows).map (fun _ => c)).eraseDups = [c] := by
  have : (r :: rows).map (fun _ => c) = List.replicate (rows.length + 1) c := by
    simp [List.map_const', List.replicate_succ]
  rw [this, replicate_eraseDups]

/-- `select 0 as v0, city` read back as `select r.v0`: one row; with its
dedup folded away, a row per tree. -/
def sixTrees : List Row := [[some 1], [some 1], [some 1], [some 1], [some 2], [some 2]]

theorem constant_column_kept_repeats :
    (sixTrees.map (fun _ => some 0)).eraseDups = [some 0] ∧
      (sixTrees.map (fun _ => some 0)).length = 6 := by decide

/-- `(city, v1)` with `v1 = count(max(h)) over (partition by city order by
sum(h))`: the window ranks rows inside a city, so a total grouped by
`(v1, city)` reads each row's own value. -/
def rankedInCity : List Row := [[some 1, some 0], [some 1, some 1], [some 1, some 2]]

def sumWhere (p : Row → Bool) (rows : List Row) : Nat :=
  ((rows.filter p).map (fun r => (col 1 r).getD 0)).sum

theorem window_over_total_keyed_by_rows :
    (project [1, 0] rankedInCity).map
        (fun t => sumWhere (fun r => [1, 0].map (col · r) == t) rankedInCity) =
      [0, 1, 2] ∧
      sumWhere (fun r => col 0 r == some 1) rankedInCity = 3 := by decide

/-- `v0 = count(..) by form0 * sum(h)` with `having v0 >= 5`: the HAVING
decides a group by its aggregate, so moving it into the WHERE tests each
row's own `h` and drops a group whose total passes (73053). -/
theorem having_over_aggregate_is_no_row_filter :
    ([2, 3].sum ≥ 5) = true ∧ ([2, 3].filter (· ≥ 5)).length = 0 := by decide

/-- `s` = `select r.v0, r.city` over `r` keyed by `(city, species)`: its rows
`(v0, city)`. `v0` is a column of `s`'s identity, and city 1 holds two values
of it, so `city` does not key `s`. Keyed by it, a select of city 1 kept a row
per `v0` and the sum of its `v0` split into each row's own. -/
def nestedRows : List Row := [[some 2, some 1], [some 1, some 1], [some 1, some 2]]

def cityOne : List Row := nestedRows.filter (fun r => col 1 r == some 1)

theorem identity_column_keyed_by_siblings :
    (project [0] cityOne).length = 2 ∧
      (project [1] cityOne).length = 1 ∧
      (cityOne.map (fun r => [col 1 r])).length = 2 ∧
      (cityOne.map (fun r => (col 0 r).getD 0)).sum = 3 := by decide

/-- `select r.v0, count(r.k)` grouped by `v0`, a `by *` total of `r`: one row
per group of `v0`, so none over a rowset holding no row. Read as a grand
total (no group), it returned one row of 0. -/
def groupedCounts (rows : List Row) : List Nat :=
  (groups 0 rows).map (fun v => (rows.filter (fun r => col 0 r == v)).length)

theorem total_key_over_no_rows (rows : List Row) :
    (groupedCounts rows).length = (groups 0 rows).length := by
  simp [groupedCounts]

theorem total_key_read_as_grand_total :
    groupedCounts [] = [] ∧ [([] : List Row).length] = [0] := by decide

/-! ## Two rowsets joined (`union join r.k = t.k`)

A joined row is a row of `r`, a row of `t`, or both, paired on the key with a
NULL pairing a NULL. A truthful `subset`/`equal` declaration joins the same
rows: it only says which side has every key. -/

abbrev Joined := Option Row × Option Row

/-- The full join of `rs` and `ts` on `r.i = t.j`, NULL pairing NULL. -/
def fullJoin (i j : Nat) (rs ts : List Row) : List Joined :=
  (rs.flatMap fun r =>
      match ts.filter (fun t => col j t == col i r) with
      | [] => [(some r, none)]
      | ms => ms.map fun t => (some r, some t)) ++
    (ts.filter fun t => !rs.any (fun r => col i r == col j t)).map fun t => (none, some t)

/-- The key of a joined row: one value, read off whichever side has it. -/
def joinKey (i j : Nat) (x : Joined) : Option Nat :=
  match x with
  | (some r, _) => col i r
  | (none, some t) => col j t
  | (none, none) => none

/-- `t.c` on a joined row: NULL where `t` is padding. -/
def tCol (c : Nat) (x : Joined) : Option Nat := x.2.bind (col c)

/-- A WHERE on `t`'s columns keeps joined rows; one that fails on a NULL keeps
no row `t` pads, so no row of `r` alone. -/
theorem where_filters_a_union_join (i j c : Nat) (p : Nat → Bool) (rs ts : List Row) :
    ∀ x ∈ (fullJoin i j rs ts).filter (fun x => (tCol c x).any p), x.2.isSome := by
  intro x hx
  simp only [List.mem_filter] at hx
  rcases x with ⟨a, b⟩
  cases b <;> simp_all [tCol]

/-- `r`: `(species, min h)`; `t`: `(species, sum h)`. `where t.w1 < 2` keeps no
row: no species sums below 2. Filtered first and full-joined back to `r`, every
species of `r` came back padded. -/
def rSpecies : List Row := [[some 1, some 3], [some 2, some 2]]
def tSpecies : List Row := [[some 1, some 10], [some 2, some 2]]

theorem filtered_side_padded_back :
    ((fullJoin 0 0 rSpecies tSpecies).filter (fun x => (tCol 1 x).any (· < 2))).length = 0 ∧
      (fullJoin 0 0 rSpecies (tSpecies.filter (fun t => (col 1 t).any (· < 2)))).length = 2 := by
  decide

/-- `where r.k = v` reads the joined row's key: a row of `t` alone holding `v`
passes. Read off `r`'s own column it is NULL there and dropped. -/
theorem key_reads_either_side (i j : Nat) (t : Row) :
    joinKey i j (none, some t) = col j t := rfl

def rTag : List Row := [[some 1, some 10]]
def tTag : List Row := [[some 1, some 4], [some 2, some 2]]

theorem key_read_off_one_side :
    ((fullJoin 0 0 rTag tTag).filter (fun x => joinKey 0 0 x == some 2)).length = 1 ∧
      ((fullJoin 0 0 rTag tTag).filter (fun x => x.1.bind (col 0) == some 2)).length = 0 := by
  decide

/-- `subset join r.k = t.k`: every key of `t` is a key of a joined row, the
ones `r` lacks included. -/
theorem subset_join_keeps_superset_keys (i j : Nat) (rs ts : List Row) (t : Row)
    (h : t ∈ ts) : ∃ x ∈ fullJoin i j rs ts, joinKey i j x = col j t := by
  by_cases hr : rs.any (fun r => col i r == col j t)
  · obtain ⟨r, hr, he⟩ := List.any_eq_true.mp hr
    refine ⟨(some r, some t), ?_, by simp [joinKey, eq_of_beq he]⟩
    simp only [fullJoin, List.mem_append, List.mem_flatMap]
    refine Or.inl ⟨r, hr, ?_⟩
    have ht : t ∈ ts.filter (fun t => col j t == col i r) := by
      simp [List.mem_filter, h, eq_of_beq he]
    generalize ts.filter (fun t => col j t == col i r) = ms at ht ⊢
    cases ms with
    | nil => simp at ht
    | cons m rest => exact List.mem_map.mpr ⟨t, ht, rfl⟩
  · refine ⟨(none, some t), ?_, rfl⟩
    simp only [fullJoin, List.mem_append, List.mem_map, List.mem_filter]
    exact Or.inr ⟨t, ⟨h, by simpa using hr⟩, rfl⟩

/-- `r` keyed by species holding Acer; `t` by species holding Acer and Tilia.
A value of `r` beside a count over the joined rows: joined back INNER on the
key (both read partial), Tilia, which `r` lacks, was dropped. -/
def rAcer : List Row := [[some 1, some 1]]
def tAcerTilia : List Row := [[some 1, some 2], [some 2, some 1]]

theorem subset_join_read_inner :
    ((fullJoin 0 0 rAcer tAcerTilia).map (joinKey 0 0)) = [some 1, some 2] ∧
      ((rAcer.filter fun r => tAcerTilia.any (fun t => col 0 t == col 0 r)).map (col 0)) =
        [some 1] := by
  decide

/-- A `by *` total over the joined rows and the rows the select shows both
read the WHERE-kept rows. Hosted on the total's input alone, the shown rows
were every joined row. -/
theorem total_and_rows_read_kept_rows (p : Joined → Bool) (xs : List Joined) :
    (xs.filter p).all p := by
  simp [List.all_filter]

def cityR : List Row := [[some 1, some 4], [some 2, some 2]]
def cityT : List Row := [[some 1, some 5], [some 2, some 7]]

theorem total_hosted_alone :
    ((fullJoin 0 0 cityR cityT).filter (fun x => joinKey 0 0 x == some 1)).length = 1 ∧
      (fullJoin 0 0 cityR cityT).length = 2 := by
  decide

/-- An aggregate of `t`'s column reads each row of `t` once, however many rows
of `r` it joined: `r` holds `(x, broadleaf)` and `(x, linden)`, both with
`v0 = 1`, beside `t`'s one row of `x`. Summed over the joined rows of the
group `(x, 1)` it counted that row twice (open in the `joins` family). -/
def rTwo : List Row := [[some 1, some 1, some 1], [some 1, some 2, some 1]]
def tOne : List Row := [[some 1, some 3]]

theorem joined_aggregate_reads_each_row_once :
    (((fullJoin 0 0 rTwo tOne).filterMap (·.2)).eraseDups.map (fun t => (col 1 t).getD 0)).sum
        = 3 ∧
      (((fullJoin 0 0 rTwo tOne).filterMap (·.2)).map (fun t => (col 1 t).getD 0)).sum = 6 := by
  decide

/-- `r.c` on a joined row: NULL where `r` is padding. -/
def rCol (c : Nat) (x : Joined) : Option Nat := x.1.bind (col c)

/-- A column of `r` holding a `by *` total is a column of `r`'s rows: a row of
`t` alone reads it NULL, whatever the total is. -/
theorem total_column_padded (c : Nat) (t : Row) : rCol c (none, some t) = none := rfl

/-- `r`: `(k, total)` with one key; `t` holds a second key. Read as a value of
one row (what `SINGLE_ROW` told the join plan), the total met every row of `t`,
the one `r` lacks included: the keyless join the planner refused. -/
def rTotal : List Row := [[some 1, some 5]]
def tKeys : List Row := [[some 1], [some 2]]

theorem total_read_as_one_row :
    ((fullJoin 0 0 rTotal tKeys).map (fun x => [rCol 1 x, joinKey 0 0 x])).eraseDups =
        [[some 5, some 1], [none, some 2]] ∧
      (tKeys.map (fun t => [some 5, col 0 t])) = [[some 5, some 1], [some 5, some 2]] := by
  decide

/-- `select t.w0, r.v0, min(r.v0) by t.w0`: the columns shown are one joined
row's, so their tuples are the joined rows' tuples. -/
theorem shown_columns_are_one_rows (xs : List Joined) (v : List (Option Nat))
    (h : v ∈ (xs.map (fun x => [tCol 1 x, rCol 1 x])).eraseDups) :
    ∃ x ∈ xs, [tCol 1 x, rCol 1 x] = v := by
  simpa [List.mem_eraseDups] using h

/-- `r` and `t` keyed by tag: `(x, 4)`, `(y, 2)` each. Read `t.w0` off the
aggregate's groups and `r.v0` off `r`, paired on nothing, every `w0` met every
`v0`: four tuples where the joined rows hold two. -/
def rByTag : List Row := [[some 1, some 4], [some 2, some 2]]

theorem group_key_read_off_the_aggregate :
    ((fullJoin 0 0 rByTag rByTag).map (fun x => [tCol 1 x, rCol 1 x])).eraseDups.length = 2 ∧
      (rByTag.flatMap (fun t => rByTag.map (fun r => [col 1 t, col 1 r]))).eraseDups.length
        = 4 := by
  decide

/-- Sharing a column is not enough: `r` keyed by `(city, tag)`, joined to `t`
on `city`. The aggregate `by t.w0, r.tag` and `r` share `tag`, which fixes
neither `w0` nor `v0`, so paired on it every `v0` of a tag met every `w0` of
that tag: six tuples where the joined rows hold four. A pairing is exact
only as a lookup, its shared columns fixing one side's. -/
def rCityTag : List Row :=
  [[some 1, some 1, some 3], [some 1, some 2, some 1], [some 2, some 1, some 1],
   [some 2, some 2, some 1]]
def tCity : List Row := [[some 1, some 5], [some 2, some 7]]

theorem shared_key_that_fixes_nothing :
    ((fullJoin 0 0 rCityTag tCity).map
        (fun x => [rCol 1 x, rCol 2 x, tCol 1 x])).eraseDups.length = 4 ∧
      (let joined := fullJoin 0 0 rCityTag tCity
       let groups := (joined.map (fun x => [tCol 1 x, rCol 1 x])).eraseDups
       let rs := (rCityTag.map (fun r => [col 1 r, col 2 r])).eraseDups
       (groups.flatMap (fun g => (rs.filter (fun r => r.head? == g.tail.head?)).map
          (fun r => [r.head?.join, r.tail.head?.join, g.head?.join]))).eraseDups.length)
        = 6 := by
  decide

/-- A window over the joined rows ranks one joined row's columns: `select
r.k, t.c, rank t.c` reads the `(k, c)` tuples the joined rows hold. Folded into
a window over `t.c` alone, `t`'s rows met `r`'s on nothing: every key of `r`
beside every city, four tuples where the joined rows hold three. -/
def rForms : List Row := [[some 1], [some 2]]
def tFormCity : List Row := [[some 1, some 1], [some 3, some 1], [some 2, some 2]]

theorem window_reads_joined_rows :
    ((fullJoin 0 0 rForms tFormCity).map (fun x => [rCol 0 x, tCol 1 x])).eraseDups.length
        = 3 ∧
      (rForms.flatMap (fun r => (tFormCity.map (col 1)).eraseDups.map
        (fun c => [col 0 r, c]))).length = 4 := by
  decide

/-- `rank v` among `xs`: one more than the values below it. -/
def rankOf (v : Nat) (xs : List Nat) : Nat := 1 + (xs.filter (· < v)).length

/-- `where t.c = 1` keeps keys 1 and 3 of the joined rows: 3 ranks second.
Ranked over every joined row and filtered after, it ranked fourth. -/
def keysCities : List (Nat × Nat) := [(1, 1), (3, 1), (1, 2), (2, 2)]

theorem window_ranks_kept_joined_rows :
    (let kept := (keysCities.filter (·.2 == 1)).map (·.1)
     kept.map (rankOf · kept)) = [1, 2] ∧
      (let all := keysCities.map (·.1)
       ((keysCities.filter (·.2 == 1)).map (·.1)).map (rankOf · all)) = [1, 4] := by
  decide

/-- Under `subset join r.k = t.k` the key reads either side as under a union:
`r`'s keys are among `t`'s, and `where r.k = 2` keeps the row of `t` alone
holding 2. Read as `r`'s own column the row was dropped
(`key_read_off_one_side` is the same pair of sides). -/
theorem subset_key_reads_either_side :
    (rTag.map (col 0)).all (fun k => (tTag.map (col 0)).contains k) ∧
      ((fullJoin 0 0 rTag tTag).filter (fun x => joinKey 0 0 x == some 2)).length = 1 := by
  decide

/-- An aggregate of `r`'s columns reads `r`'s rows once each: `r` holds
`(x, a1)`, `t` four rows of `x`. In the group `(a1, 1)` the joined rows repeat
`r`'s row four times; counted over them `count(r.tree_id)` was 4, where `r`
has one row (8085). The aggregate's input is first brought to its own grain,
`r`'s rows; a count of a group key is then whether the group holds it. -/
def rOneTree : List Row := [[some 1, some 1]]
def tFour : List Row :=
  [[some 1, some 1], [some 1, some 2], [some 1, some 3], [some 1, some 4]]

theorem key_count_reads_its_values :
    (((fullJoin 0 0 rOneTree tFour).filterMap (fun x => rCol 1 x)).eraseDups.length = 1) ∧
      ((fullJoin 0 0 rOneTree tFour).filterMap (fun x => rCol 1 x)).length = 4 := by
  decide

/-- The same repeat under a sum: `sum(r.v0)` by `r.tree_id, t.w0` summed `r`'s
one row once per row of `t` it joined (248, 345, 1527). Read at `r`'s grain
it is that row's value. -/
theorem repeated_row_sums_once :
    (rOneTree.filterMap (col 1)).sum = 1 ∧
      ((fullJoin 0 0 rOneTree tFour).filterMap (fun x => rCol 1 x)).sum = 4 := by
  decide

/-- The rows the select shows are the WHERE-kept joined rows, whatever
aggregate sits beside them: `where r.k = 2` beside `max(r.v0)` by the key
keeps the one row `t` alone holds. A column of `r` read off its rowset past
the aggregate's filtered input showed every key (935). -/
theorem shown_rows_read_kept_rows :
    ((fullJoin 0 0 rTag tTag).filter (fun x => joinKey 0 0 x == some 2)).map
        (fun x => [joinKey 0 0 x, rCol 1 x, tCol 1 x]) = [[some 2, none, some 2]] ∧
      ((fullJoin 0 0 rTag tTag).map (fun x => [joinKey 0 0 x, rCol 1 x, tCol 1 x])).length
        = 2 := by
  decide

/-- A WHERE that holds on NULL keeps joined rows like any other: `where t.c is
null` keeps the row of `r` alone, where `t` pads `c`, and drops the joined
one. Hosted at the aggregate beside it alone, FINAL showed both (801, 920);
reapplied where FINAL re-joins a side it narrowed (`subset`), or reads a
presence probe off a side FINAL pads, it read padding as a NULL that passed. -/
def tFirst : List Row := [[some 1, some 5]]

theorem null_test_reads_kept_rows :
    ((fullJoin 0 0 cityR tFirst).filter (fun x => tCol 1 x == none)).map (joinKey 0 0) =
        [some 2] ∧
      ((fullJoin 0 0 cityR tFirst).map (joinKey 0 0)) = [some 1, some 2] := by
  decide

/-- A scalar over a join key reads the joined key: `upper(r.k)` on a row of `t`
alone is `upper` of `t`'s key. Computed on `r`'s rows and padded after, it was
NULL there (1004, 40595). -/
theorem scalar_reads_joined_key (f : Nat → Nat) (i j : Nat) (t : Row) :
    (joinKey i j (none, some t)).map f = (col j t).map f := rfl

theorem scalar_computed_on_one_side :
    ((fullJoin 0 0 rTag tTag).map (fun x => (joinKey 0 0 x).map (· + 1))) =
        [some 2, some 3] ∧
      ((fullJoin 0 0 rTag tTag).map (fun x => (rCol 0 x).map (· + 1))) = [some 2, none] := by
  decide

/-- A WHERE holding on NULL over `t`'s column reads the joined rows: `t.c is
null` keeps no row where every row of `t` holds `c`. Pushed inside `t`'s
rowset, it filtered `t` to nothing and `r`'s rows, padded, passed (3441). -/
def rKeys : List Row := [[some 1], [some 2]]
def tTagged : List Row := [[some 1, some 4], [some 2, some 2]]

theorem null_test_reads_joined_rows :
    ((fullJoin 0 0 rKeys tTagged).filter (fun x => tCol 1 x == none)).length = 0 ∧
      ((fullJoin 0 0 rKeys (tTagged.filter (fun t => col 1 t == none))).filter
        (fun x => tCol 1 x == none)).length = 2 := by
  decide

/-- A WHERE aggregate keyed by `t`'s key groups `t`'s rows of the join: beside
an empty `r` the joined rows are `t`'s, and the gate keeps the form summing 5.
Capped to keep only `r`'s rows, as a gate beside the select's rows is, it kept
none (40938). -/
def tGate : List Row := [[some 1, some 5]]

theorem side_gate_keeps_its_side :
    ((fullJoin 0 0 [] tGate).filter (fun x => (tCol 1 x).any (· ≥ 5))).length = 1 ∧
      (([] : List Row).length = 0) := by
  decide

/-- An aggregate over the WHERE-kept joined rows already holds the completed
key: `not (t.k is null)` keeps `t`'s city. Joined again to `r` to complete the
key, `r`'s rejected city came back padded (3684). -/
def rCityB : List Row := [[some 2, some 2]]
def tCityA : List Row := [[some 1, some 3]]

theorem completed_axis_read_once :
    ((fullJoin 0 0 rCityB tCityA).filter (·.2.isSome)).map (joinKey 0 0) = [some 1] ∧
      (fullJoin 0 0 rCityB
          (((fullJoin 0 0 rCityB tCityA).filter (·.2.isSome)).filterMap (·.2))).map
        (joinKey 0 0) = [some 2, some 1] := by
  decide

/-- A window over an aggregate's groups ranks the groups the WHERE kept:
`where t.w0 = 5` keeps one group, ranked first. Ranked over every group and
filtered after, it ranked second (3781). -/
theorem window_ranks_kept_groups :
    (let kept := [3, 5].filter (· == 5)
     kept.map (rankOf · kept)) = [1] ∧
      (([3, 5].filter (· == 5)).map (rankOf · [3, 5])) = [2] := by
  decide

/-- `subset join r.k = t.k`, `r`'s keys among `t`'s: no joined row pads `t`, so
`t.c is null` holds on a joined row exactly where `t`'s own row does, and
reapplied at FINAL it reads no padding. Left to the aggregate's input alone,
FINAL showed every row of `t`, the ones the WHERE rejected included (54051). -/
def tForms : List Row := [[some 1, some 15], [some 2, some 2], [some 3, none]]
def rInT : List Row := [[some 1, some 7]]

theorem superset_side_null_test_holds :
    (fullJoin 0 0 rInT tForms).all (fun x => x.2.isSome) ∧
      ((fullJoin 0 0 rInT tForms).filter (fun x => tCol 1 x == none)).length = 1 ∧
      (fullJoin 0 0 [] tForms).length = 3 := by
  decide

/-- A non-NULL `union` key is either side's: `where t.k = 2` keeps the row
of `r` alone. Read as proof that `t` is present, the join was narrowed INNER
and the row dropped (60204). -/
theorem union_key_forces_no_side :
    ((fullJoin 0 0 rCityB tCityA).filter (fun x => joinKey 0 0 x == some 2)).length = 1 ∧
      ((fullJoin 0 0 rCityB tCityA).filter
        (fun x => joinKey 0 0 x == some 2 && x.2.isSome)).length = 0 := by
  decide

/-- A scalar over a presence probe reads it on the joined rows: `not (r.k is
not null)` keeps the row of `t` alone. Computed on `r`'s own rows, where `r`
is always present, it kept none (61441). -/
theorem probe_scalar_reads_joined_rows :
    ((fullJoin 0 0 rCityB tCityA).filter (fun x => !x.1.isSome)).length = 1 ∧
      (rCityB.filter (fun _ => !true)).length = 0 := by
  decide

/-- A WHERE gate keyed by `t.city` keeps joined rows, each a row of `t` paired
with `r` on the key. Standing in for `t`'s rowset, it was crossed with every
row of `r` on nothing (61305). -/
def rFormsV : List Row := [[some 1, some 5], [some 2, some 2]]
def tCities : List Row := [[some 1, some 1], [some 1, some 2]]

theorem gate_keeps_its_relation :
    ((fullJoin 0 0 rFormsV tCities).filter (fun x => (tCol 1 x).isSome)).length = 2 ∧
      (rFormsV.flatMap fun r => tCities.map fun t => (r, t)).length = 4 := by
  decide

/-- Rows that read every row of `t` through the join hold every key `t` has
that the WHERE kept: `t` is a lookup beside them. FULL-joined back, the key the
gate rejected came back padded (60615). -/
theorem joined_rows_read_once :
    (let kept := ((fullJoin 0 0 rCityB tCityA).filter (·.1.isSome)).filterMap (·.1)
     (fullJoin 0 0 kept tCityA).length = 2 ∧ kept.length = 1) := by
  decide

/-- A column of `t` on the joined rows has a NULL group `t`'s own rows lack:
the rows of `r` alone. A group by `t.w0` joined to `t` before the join padded
it met none of them (7716). -/
theorem padded_key_groups_read_once :
    (fullJoin 0 0 rCityB tCityA).map (tCol 1) = [none, some 3] ∧
      (tCityA.map (col 1)).all (·.isSome) := by
  decide

/-- A total under a WHERE that keeps a row `t` pads is over that row too:
`where t.k = 2` keeps the row of `r` alone, where `t`'s own rows under the
key are none. INNER-joined, the empty total returned no row (69864, 64812,
63652); LEFT-joined as a lookup it is NULL there, which a `sum` is over no
row, but a `count` is 0, so a count reads the joined rows. -/
theorem total_reads_joined_rows :
    ((fullJoin 0 0 rCityB tCityA).filter (fun x => joinKey 0 0 x == some 2)).length = 1 ∧
      (tCityA.filter (fun t => col 0 t == some 2)).length = 0 := by
  decide

/-- A column of `t` in an aggregate's `by` splits `r`'s rows where `r`'s own
columns do not fix it: `r`'s two forms share a city and join `t`'s two cities.
By `t.city, r.city` the min reads two groups; dropped from the `by` as if
`r.city` fixed it, the groups merged (40487). -/
def rFormCity : List Row := [[some 1, some 1, some 3], [some 2, some 1, some 1]]
def tFormCity2 : List Row := [[some 1, some 1], [some 2, some 2]]

theorem partner_column_splits_rows :
    ((fullJoin 0 0 rFormCity tFormCity2).map (fun x => [tCol 1 x, rCol 1 x])).eraseDups.length
        = 2 ∧
      ((fullJoin 0 0 rFormCity tFormCity2).map (fun x => rCol 1 x)).eraseDups.length = 1 := by
  decide

/-- A `union` key on a row of `r` alone is `r`'s key, beside `t`'s columns
padded: the key fixes no column of `t` there. Read through `t`'s own
dependencies, every key held a value of `t` (87373, 88127). -/
theorem padded_column_fixes_no_row :
    (fullJoin 0 0 cityR tFirst).map (fun x => (joinKey 0 0 x, tCol 1 x)) =
        [(some 1, some 5), (some 2, none)] ∧
      (tFirst.map (col 1)).all (·.isSome) := by
  decide

/-- `r.species → r.k` holds on `r`'s rows, but on the joined rows `r` pads,
`r.species` is one NULL group over many keys. Grouped by `r.species`, an
aggregate of `t` read the rows of each key apart: `avg(t.w) by r.species`
rendered as `t.w` (87373), or as one key's value (88127). -/
def rOne : List Row := [[some 1, some 9]]
def tThree : List Row := [[some 1, some 5], [some 2, some 7], [some 3, some 2]]

theorem own_column_fixes_key_on_own_rows :
    ((fullJoin 0 0 rOne tThree).filter (fun x => rCol 1 x == none)).map (joinKey 0 0) =
        [some 2, some 3] ∧
      (rOne.map (fun r => (col 1 r, col 0 r))).eraseDups.length =
        (rOne.map (col 1)).eraseDups.length := by
  decide

/-- A proof on a `union` key keeps the side the key is read off, padded or
not: `where k = 1` keeps the row `t` alone holds. Read as proof `r` is
present beside the other side's columns, the join was narrowed and the row
dropped (88992). -/
theorem union_key_proof_keeps_padded_side :
    ((fullJoin 0 0 rCityB tCityA).filter (fun x => joinKey 0 0 x == some 1)).map
        (·.1.isSome) = [false] := by
  decide

/-- Under `subset join r.k = t.k` every joined row holds `t`, so a NULL test
on the key reads `t`'s rows: the row of `t` with no key is kept as it is in
`t`. Hosted beside a `by *` total alone, FINAL reapplied nothing (83532). -/
def tNullKey : List Row := [[some 1, some 4], [none, some 2]]

theorem subset_key_null_test_holds :
    (fullJoin 0 0 rInT tNullKey).all (fun x => x.2.isSome) ∧
      ((fullJoin 0 0 rInT tNullKey).filter (fun x => joinKey 0 0 x == none)).length =
        (tNullKey.filter (fun t => col 0 t == none)).length := by
  decide

/-- Under `subset join r.k = t.k`, `r`'s keys among `t`'s, a NULL test on `r`'s
column holds on the row of `t` alone, where `r` pads: it reads the joined rows,
not `r`'s. Hosted on `r`'s rows beside a `by *` total alone, FINAL showed every
row of `t` (8572, 2332). -/
def rSub : List Row := [[some 1, some 3]]
def tSup : List Row := [[some 1, some 10], [some 2, some 5]]

theorem subset_side_null_test_holds :
    ((fullJoin 0 0 rSub tSup).filter (fun x => rCol 1 x == none)).length = 1 ∧
      (rSub.filter (fun r => col 1 r == none)).length = 0 := by
  decide

/-- A WHERE that holds on NULL (`not (sum(r.v) by r.c = 5)`, two-valued) keeps
the row of `t` alone, where `r.c` is NULL. Its reads are `r`'s, which `t`'s key
fixes on `r`'s rows only: evaluated on `r`'s rows and joined back, the row of
`t` alone was lost (5000). -/
theorem null_absorbing_where_reads_padded_rows :
    ((fullJoin 0 0 rOne tThree).filter (fun x => !(rCol 1 x == some 5))).length = 3 ∧
      (rOne.filter (fun r => !(col 1 r == some 5))).length = 1 := by
  decide

/-- `r`'s keys among `t`'s superset: the joined rows hold every row of `r`, so
a LEFT join keeping `r` reads them as the FULL join does. The rows a WHERE kept
off it hold every key of `r` it did not reject: `r` is their lookup, and
FULL-joined back the rejected key came back (120503). -/
theorem narrowed_join_reads_every_row :
    (fullJoin 0 0 tForms rInT).all (·.1.isSome) ∧
      (let kept := ((fullJoin 0 0 tForms rInT).filter (·.2.isNone)).filterMap (·.1)
       kept.length = 2 ∧ (fullJoin 0 0 kept tForms).length = 3) := by
  decide

/-- Under `subset join r.k = t.k`, `r`'s keys among `t`'s, `r` pads as a
`union` side does: the row of `t` alone holds the key without `r`'s rows, so a
fallback over `r`'s column (`coalesce(r.c, 0)`, a CASE's ELSE) fires there.
Evaluated on `r`'s rows and joined back it was NULL. -/
theorem subset_side_absorbs_on_padded_rows :
    (fullJoin 0 0 rSub tSup).map (fun x => (rCol 1 x).getD 0) = [3, 0] ∧
      (rSub.map (fun r => (col 1 r).getD 0)) = [3] := by
  decide

/-- A WHERE hosted at an aggregate filters the aggregate's rows, not the rows
FINAL reads off an unfiltered side: `where k = 2` keeps one row of `t` when
`r` holds none. Left unapplied at FINAL beside a `by *` total, both rows of `t`
were shown (122736). -/
theorem barrier_filters_only_its_rows :
    ((fullJoin 0 0 [] tSup).filter (fun x => joinKey 0 0 x == some 2)).length = 1 ∧
      (fullJoin 0 0 [] tSup).length = 2 := by
  decide

/-- `t`'s rows at `(k, v)`: two share key 1. A WHERE gates the rows an
aggregate reads, so `sum(t.v) by t.k` beside `r` sums only the rows it keeps.
Hosted at FINAL alone it filtered rows past the aggregate, which summed both
(84357: 8, not 3). -/
def tAgg : List Row := [[some 1, some 3], [some 1, some 5]]

def sumV (rows : List Row) : Nat := (rows.filterMap (col 1)).foldl (· + ·) 0

theorem where_gates_aggregate_input :
    sumV (tAgg.filter (fun r => !(col 1 r == some 5))) = 3 ∧ sumV tAgg = 8 := by
  decide

/-- Under `subset join t.k = r.k`, `t`'s keys among `r`'s, every row of `t` has
a partner in `r`. A WHERE that rejects `r`'s row takes the row of `t` beside it
along: FULL-joined back onto the rows the WHERE kept, `t`'s row came back alone
(95660). -/
theorem subset_side_shed_with_partner :
    (fullJoin 0 0 rOne [[some 1, some 2]]).all (·.1.isSome) ∧
      (fullJoin 0 0 [] [[some 1, some 2]]).length = 1 ∧
      ((fullJoin 0 0 [] [[some 1, some 2]]).filter (·.1.isSome)).length = 0 := by
  decide

/-- A presence probe on `t`'s key reads `t`'s own column: NULL on the row of
`r` alone, where the joined key holds `r`'s value. Wired to `r`'s key as an
input, it made `r` a parent of `t`'s boundary, whose columns `r` cannot
supply, and the plan rendered none of them (122158). -/
theorem presence_probe_reads_own_side :
    (fullJoin 0 0 [[some 1]] []).map (tCol 0) = [none] ∧
      (fullJoin 0 0 [[some 1]] []).map (joinKey 0 0) = [some 1] := by
  decide

/-- `where t.k is null or min(r.v) by r.k >= 1` on `r`'s row `(1, NULL)`,
which `t` pads: the probe reads `t`'s own key, NULL, and keeps the row. A
WHERE aggregate keyed by the join key computed the probe from the key it
groups by, the joined key `r` holds, and dropped the row (206983, 182774). -/
def keepsPadded (probe : Joined → Option Nat) (x : Joined) : Bool :=
  (probe x).isNone || ((rCol 1 x).map (fun v => decide (v ≥ 1))).getD false

theorem probe_off_grain_key_drops_padded_row :
    ((fullJoin 0 0 [[some 1, none]] []).filter (keepsPadded (tCol 0))).length = 1 ∧
      ((fullJoin 0 0 [[some 1, none]] []).filter (keepsPadded (joinKey 0 0))).length = 0 := by
  decide

/-- `sum(r.v) by t.s` over two rows of `r` (forms NULL and 2, `v` 1 each)
that `t` pads: both read `t.s` NULL, one group summing 2. Grouped by the
joined key too (the host pairs on it), the NULL group split in two, each
summing 1, and `where sum(r.v) by t.s != 1` dropped both (208609). -/
def groupSum (same : Joined → Joined → Bool) (xs : List Joined) (x : Joined) : Nat :=
  ((xs.filter (same x)).map fun y => (rCol 1 y).getD 0).foldl (· + ·) 0

def paddedPair : List Joined := fullJoin 0 0 [[none, some 1], [some 2, some 1]] []

theorem padded_null_group_split_by_join_key :
    paddedPair.map (groupSum (fun a b => tCol 1 a == tCol 1 b) paddedPair) = [2, 2] ∧
      paddedPair.map
          (groupSum (fun a b => tCol 1 a == tCol 1 b && joinKey 0 0 a == joinKey 0 0 b)
            paddedPair) = [1, 1] := by
  decide

/-- `t` at `(k, w)` is unique on `k`, so it bridges rows holding `k` to a
value keyed by `w` with one partner a row. Taken as unique on columns it does
not hold, it was refused as a bridge and the two were joined on nothing:
every row beside every value (131414). -/
def tByForm : List Row := [[some 1, some 4], [some 2, some 1]]
def rankedByForm : List Row := [[some 1, some 1], [some 1, some 2], [some 2, some 1]]

theorem bridge_unique_on_its_key :
    (fullJoin 0 0 rankedByForm tByForm).length = 3 ∧
      (rankedByForm.flatMap fun r => tByForm.map fun t => (r, t)).length = 6 := by
  decide

/-- `r` at `k`, `t` at `(k, tag)`. `where t.tag is null` keeps the row of `r`
alone and drops `r`'s row beside a tagged `t`. Applied to `t`'s rows before an
aggregate of `t` grouped by `k`, then LEFT-joined from `r`, every key of `r`
came back. -/
def rPadKeys : List Row := [[some 1], [some 2]]
def tPadTagged : List Row := [[some 1, some 1]]

theorem padded_null_test_drops_partnered_keys :
    ((fullJoin 0 0 rPadKeys tPadTagged).filter (fun x => tCol 1 x == none)).map
        (joinKey 0 0) = [some 2] ∧
      (rPadKeys.map (col 0)).length = 2 := by
  decide

/-- `r` at `(k, v)`, `t` at `(k, tag)`. `sum(r.v) by t.tag` has a NULL group
holding `r`'s padded row. Read off an INNER join of the sides, that group
was lost (135371). -/
def rValued : List Row := [[some 1, some 10], [some 2, some 2]]

def padSum (xs : List Joined) : Nat :=
  ((xs.filter (fun x => tCol 1 x == none)).filterMap (rCol 1)).foldl (· + ·) 0

theorem where_aggregate_groups_padded_rows :
    padSum (fullJoin 0 0 rValued tPadTagged) = 2 ∧
      padSum ((fullJoin 0 0 rValued tPadTagged).filter (·.2.isSome)) = 0 := by
  decide

/-- `subset join t.c = r.c`, `r` at `(c, s, v)`. `where r.v is null` keeps
one row of `r`; a total by `r.c` over the kept rows has city 1, which holds
both rows of `r`. Joined back on the city alone it kept the row the WHERE
rejected (61748). -/
def rCitySpecies : List Row := [[some 1, some 1, some 3], [some 1, some 2, none]]

theorem total_by_coarser_key_fixes_no_row :
    ((fullJoin 0 0 rCitySpecies [[some 1, some 5]]).filter
        (fun x => rCol 2 x == none)).length = 1 ∧
      (rCitySpecies.filter (fun r => col 0 r == some 1)).length = 2 := by
  decide

/-- `t` at `(c, w)`, two rows in city 1. A WHERE hosted at the aggregates
keeps one; their groups hold the kept `t.w`. Read off `t`'s own rowset, both
rows of city 1 were shown (81985). -/
def tCityTwo : List Row := [[some 1, some 8], [some 1, none]]

theorem host_holds_kept_columns :
    ((fullJoin 0 0 [[some 1]] tCityTwo).filter
        (fun x => (tCol 1 x).any (· > 5))).length = 1 ∧
      (tCityTwo.filter (fun t => col 0 t == some 1)).length = 2 := by
  decide

/-- `union join r.s = t.s`, `r` at `(c, s)`, `t` at `(s, w)`, city 2 holding
species 1 (`w` 7) and 4 (`w` 2). `rank t.w over r.c` ranks the rows the
WHERE kept: `where t.s = 4` leaves species 4 first. Left to FINAL under
`union`, the atom filtered the ranks, and species 4 came second (2553). -/
def rCitySpeciesB : List Row := [[some 2, some 1], [some 2, some 4]]
def tSpeciesW : List Row := [[some 1, some 7], [some 4, some 2]]

def rankDesc (v : Nat) (xs : List Nat) : Nat := 1 + (xs.filter (· > v)).length

theorem where_on_union_key_filters_ranked_rows :
    rankDesc 2 (((fullJoin 1 0 rCitySpeciesB tSpeciesW).filter
        (fun x => joinKey 1 0 x == some 4)).filterMap (tCol 1)) = 1 ∧
      rankDesc 2 ((fullJoin 1 0 rCitySpeciesB tSpeciesW).filterMap (tCol 1)) = 2 := by
  decide

/-- A WHERE no row passes leaves its host empty. A `by *` total made `r`'s
rowset look finer than the host (the total's one value counted as a key), so
FINAL walked from `r` and joined the host onto it, keeping every row of `r`
(89209). -/
theorem total_makes_no_rowset_finer :
    (fullJoin 0 0 rPadKeys []).length = 2 ∧
      ((fullJoin 0 0 rPadKeys []).filter (·.2.isSome)).length = 0 := by
  decide

/-- A total over no rows is NULL beside the rows. `subset join t.k = r.k`:
`r` keeps a row `t` lacks, so `avg(t.w) by *` over `t`'s kept rows may be
empty while the select has rows. Cross-joined INNER, the empty total dropped
them all; LEFT-joined, the row reads NULL (138254). -/
theorem empty_total_pads_subset_rows :
    (rPadKeys.flatMap fun r => ([] : List Row).map fun t => (r, t)).length = 0 ∧
      (rPadKeys.map fun r => (r, (none : Option Row))).length = 2 := by
  decide

/-- `union join r.k = t.k`, `t` holding key 1 with a NULL `w`. Under
`where t.w is null` key 2, padded, keeps its one row, so `count(t.x)` over
its group is 0. Counted off `t`'s own kept rows it has no group, and the
lookup read NULL (`count(t.tree_id)` by `r.tag`). -/
def tKeyNullW : List Row := [[some 1, none]]

def keptAtTwo : List Joined :=
  (fullJoin 0 0 rPadKeys tKeyNullW).filter
    (fun x => joinKey 0 0 x == some 2 && tCol 1 x == none)

theorem padded_group_counts_zero :
    keptAtTwo.length = 1 ∧ (keptAtTwo.filterMap (tCol 0)).length = 0 ∧
      (tKeyNullW.filter (fun t => col 0 t == some 2)).length = 0 := by
  decide

/-- `union join r.k = t.k` under `where t.k = 2`: one joined row is kept. The
filtered groups FULL-joined back onto `r`'s own rows bring key 1 back, so a
window over them does not hold the WHERE, its groups did (89516). -/
theorem filtered_groups_rejoined_hold_no_where :
    ((fullJoin 0 0 rPadKeys [[some 1]]).filter (joinKey 0 0 · == some 2)).length = 1 ∧
      (fullJoin 0 0 rPadKeys ([[some 1]].filter (col 0 · == some 2))).length = 2 := by
  decide

/-- `union join r.k = t.k`, `t` at `(k, id, w)` holding key 1 alone. Under
`where min(t.w) by t.id != 5` the row of `r` alone has a NULL `t.id`, whose
group holds only padded rows: its value is NULL and the test rejects it, so
one joined row is kept. Filtering `t`'s own rows first and joining `r` back
keeps key 2's row too; the join, not the aggregate, owes the rejection
(`_narrow_rejected_padding`, 53709). -/
def tIdW : List Row := [[some 1, some 7, some 1]]

def keyedMinPasses (xs : List Joined) (x : Joined) : Bool :=
  match ((xs.filter (tCol 1 · == tCol 1 x)).filterMap (tCol 2)).min? with
  | some v => v != 5
  | none => false

theorem padded_rows_fail_keyed_where :
    let joined := fullJoin 0 0 rPadKeys tIdW
    (joined.filter (keyedMinPasses joined)).length = 1 ∧
      (fullJoin 0 0 rPadKeys tIdW).length = 2 := by
  decide

/-- `union join r.species = t.species`, `r` holding Acer (broadleaf) alone,
`t` four species. Grouped by `r.tree_form, t.tree_form`, the joined rows hold
four groups, three of them NULL on `r.tree_form`: the rows of `t` alone. `r`'s
own rows hold no such row, so a lookup of `r.v2 by r.tree_form` that keeps
`r`'s rows and pairs the groups onto them keeps one group of four (137479).
The groups are the rows; `r` is looked up onto them. -/
def tFourForms : List Row :=
  [[some 1, some 1], [some 2, some 1], [some 3, none], [some 4, some 2]]

theorem own_rows_hold_no_padding :
    let groups :=
      ((fullJoin 0 0 rAcer tFourForms).map fun x => (rCol 1 x, tCol 1 x)).eraseDups
    groups.length = 4 ∧
      (groups.filter fun g => rAcer.any (col 1 · == g.1)).length = 1 := by
  decide

/-- `subset join r.tree_form = t.tree_form`, `r` at `(form, v0)` holding a
NULL `v0` and a Quercus, `t` at `(form, w0)` three forms. A HAVING over `min(t.w0)
by r.v0` that holds on every group keeps all four joined rows, two of them `t`'s
alone, in `v0`'s NULL group. Preserved as the walk's first side, the groups
reached `t` only through `r`'s own rows: two rows (83855). -/
def rFormV0 : List Row := [[some 1, none], [some 1, some 2]]
def tFormW0 : List Row := [[some 1, some 7], [none, none], [some 2, some 2]]

def minByV0 (xs : List Joined) (x : Joined) : Option Nat :=
  ((xs.filter (rCol 1 · == rCol 1 x)).filterMap (tCol 1)).min?

theorem having_keeps_padded_groups :
    let joined := fullJoin 0 0 rFormV0 tFormW0
    (joined.filter fun x => minByV0 joined x != some 10).length = 4 ∧
      (joined.filter (·.1.isSome)).length = 2 := by
  decide

/-- `r` at `(city, v0, v1)` with two rows sharing `(city, v1)` (Acer's `a1` and
its NULL `v0`), joined to `t`'s one city. A select of `r.city, r.v1` beside a
rank over the joined rows shows their distinct tuples: one. A rowset column is
a column of its rows, never an aggregate of the select, so the window's rows are
no select-grain groups; read as one through `t.w0`'s body, the rows were shown
undeduplicated (10735). -/
def rSplitByV0 : List Row := [[some 1, some 1, some 1], [some 1, none, some 1]]

theorem window_rows_dedup_to_shown :
    let ranked := (fullJoin 0 0 rSplitByV0 [[some 1, some 5]]).map
      fun x => [rCol 0 x, rCol 2 x, tCol 1 x, some 1]
    ranked.length = 2 ∧ ranked.eraseDups.length = 1 := by
  decide

/-- `subset join r.species = t.species`, `r` at `(species, city)` holding two
species in one city, `t` four species. `count(r.city) by t.species where
r.city is null` reads the joined rows: the WHERE keeps the two rows of `t`
alone, each a group counting 0. Filtered on `r`'s own rows first, the WHERE
keeps none of them, and padding `t` back afterwards shows all four species,
the two it rejected included (101681). -/
def rSpeciesCity : List Row := [[some 1, some 2], [some 3, some 2]]
def tFourSpecies : List Row := [[some 1], [some 2], [some 3], [some 4]]

theorem where_on_padding_reads_joined_rows :
    let kept := (fullJoin 0 0 rSpeciesCity tFourSpecies).filter (rCol 1 · == none)
    kept.length = 2 ∧ kept.all (fun x => (rCol 1 x).isNone) ∧
      (fullJoin 0 0 (rSpeciesCity.filter (col 1 · == none)) tFourSpecies).length = 4 := by
  decide

/-- `equal join r.tag = t.tag`, `r` at `(tag, tree_id)` four trees tagged `x`
and two `y`, `t` three of them. `sum(r.v0) by r.v0, r.tag, t.tree_id` reduces
`r.tag` out of its grain through `t.tree_id -> t.tag = r.tag`; the joined rows
show three `(r.tag, t.tree_id)` tuples. Read off `r`'s own rows and paired with
the groups on `r.v0` alone (one value), every tag met every tree: six (45002).
The group's grain fixes `r.tag`, so it is read off the group. -/
def rTagId : List Row :=
  [[some 1, some 1], [some 1, some 3], [some 1, some 4], [some 1, some 6],
    [some 2, some 2], [some 2, some 5]]
def tTagId : List Row := [[some 1, some 1], [some 1, some 3], [some 2, some 5]]

theorem grain_fixed_column_read_off_group :
    ((fullJoin 0 0 rTagId tTagId).filterMap fun x =>
        if x.2.isSome then some (rCol 0 x, tCol 1 x) else none).eraseDups.length = 3 ∧
      ((rTagId.map (col 0)).eraseDups.flatMap fun a =>
        tTagId.map fun b => (a, col 1 b)).length = 6 := by
  decide

/-- `union join r.tag = t.tag`, both sides holding the tags `x` and `y`.
`where t.tag is null` tests whether a joined row has `t`: none lacks it, so no
row passes. Tested on `t`'s own rows first, where every row has `t`, the WHERE
emptied `t` and the full join padded both rows of `r` back (57714). -/
def rTwoTags : List Row := [[some 1], [some 2]]

theorem presence_probe_tests_joined_rows :
    ((fullJoin 0 0 rTwoTags rTwoTags).filter (·.2.isNone)).length = 0 ∧
      (fullJoin 0 0 rTwoTags (rTwoTags.filter fun _ => false)).length = 2 := by
  decide

/-- `count(r.city)` beside a value of the padded group, `r` holding two of
four species. The count is computed per species of `r` and joined to `t`'s
species: the two `r` lacks are padded, and a count of an empty group is 0. A
dedup over the joined columns groups the count as a key; read as its own
count it was left NULL there (39794). -/
def countOrZero (n : Option Nat) : Nat := n.getD 0

theorem dedup_keeps_padded_count :
    let counts : List (Nat × Nat) := [(1, 1), (3, 1)]
    let padded := tFourSpecies.map fun t =>
      (counts.find? (some ·.1 == col 0 t)).map (·.2)
    (padded.filter (·.isNone)).length = 2 ∧
      (padded.map countOrZero) = [1, 0, 1, 0] := by
  decide

/-- **A rowset keeps its select's FDs.** Its columns are the select's outputs
renamed, over a subset of the model's rows (a WHERE, a HAVING, a limit only
drop rows): wherever `f` determines `g` on the model's rows, it does on the
rowset's. So `r.tree_id` fixes `r.species` as `tree_id` fixes `species`. -/
theorem rowset_keeps_select_fds {α κ ν : Type} (rows kept : List α)
    (hsub : ∀ r ∈ kept, r ∈ rows) (f : α → κ) (g : α → ν)
    (hfd : ∀ a ∈ rows, ∀ b ∈ rows, f a = f b → g a = g b) :
    ∀ a ∈ kept, ∀ b ∈ kept, f a = f b → g a = g b :=
  fun a ha b hb h => hfd a (hsub a ha) b (hsub b hb) h

/-- Without that FD the planner cannot carry `t.species` beside a group
keyed by `r.tree_id` (the `by` already dropped it through `r.tree_id ->
r.species = t.species`), so it reads it off `t`'s rows paired on a value,
`t.w0`, alone: each tree meets every species with a matching count (238518).
Here two trees of two species, `t` counting 1 per species. -/
theorem species_off_value_pairs_every_tree :
    -- (tree, its species), and t's (species, w0)
    let r : List (Nat × Nat) := [(1, 10), (2, 11)]
    let t : List (Nat × Nat) := [(10, 1), (11, 1)]
    let byValue := r.flatMap fun x => (t.filter (·.2 = 1)).map fun y => (x.1, y.1)
    let byKey := r.flatMap fun x => (t.filter (·.1 = x.2)).map fun y => (x.1, y.1)
    byValue.length = 4 ∧ byKey = [(1, 10), (2, 11)] := by
  decide

/-- `sum(t.w) by r.s` where `r` pads every row (its WHERE kept none): each
joined row reads `r.s` NULL, one group summing every `w`. Inside `r` its
`s` fixes its key, so the group was keyed by the join key too; on the padded
rows that key is `t`'s, and the NULL group split per key (236662). -/
def sumBy (same : Joined → Joined → Bool) (xs : List Joined) (x : Joined) : Nat :=
  ((xs.filter (same x)).map fun y => (tCol 1 y).getD 0).foldl (· + ·) 0

def allPadded : List Joined := fullJoin 0 0 [] [[some 1, some 5], [some 2, some 2]]

theorem padded_determinant_splits_null_group :
    allPadded.map (sumBy (fun a b => rCol 1 a == rCol 1 b) allPadded) = [7, 7] ∧
      allPadded.map
          (sumBy (fun a b => rCol 1 a == rCol 1 b && joinKey 0 0 a == joinKey 0 0 b)
            allPadded) = [5, 2] := by
  decide

/-- The split is harmless for an aggregate of the padded rowset's own
columns: they are NULL on every row it pads, so each piece reads what the
whole group does (`min(t.w1) by t.tree_id`: 183381, 213687 keep main's
plan). -/
def sumR (same : Joined → Joined → Bool) (xs : List Joined) (x : Joined) : Nat :=
  ((xs.filter (same x)).map fun y => (rCol 1 y).getD 0).foldl (· + ·) 0

theorem own_side_aggregate_ignores_split :
    allPadded.map (sumR (fun a b => rCol 1 a == rCol 1 b) allPadded) =
      allPadded.map
        (sumR (fun a b => rCol 1 a == rCol 1 b && joinKey 0 0 a == joinKey 0 0 b)
          allPadded) := by
  decide

/-- `sum(r.v) by t.g` beside `r`'s rows, `t` holding a `g` for only one of
them: the group of the joined rows `t` pads is NULL, summing 1. Looked up on
each joined row by `t.g`, NULL pairing NULL, every row reads its group's sum;
paired onto `t`'s own rows by `t.g =` first, the NULL group meets no row of
`t` and the padded row reads none (195572). -/
def tagSums : List (Option Nat × Nat) := [(some 1, 4), (none, 1)]

def tagJoined : List Joined := fullJoin 0 0 [[some 1, some 4], [some 2, some 1]] [[some 1, some 1]]

def lookupJoined (x : Joined) : Option Nat :=
  (tagSums.find? (·.1 == tCol 1 x)).map (·.2)

def lookupOwnRows (x : Joined) : Option Nat :=
  (tCol 1 x).bind fun g => (tagSums.find? (·.1 == some g)).map (·.2)

theorem padded_group_pairs_onto_joined_rows :
    tagJoined.map lookupJoined = [some 4, some 1] ∧
      tagJoined.map lookupOwnRows = [some 4, none] := by
  decide

/-- A `by *` total is one value on every row, so any key determines it: a
stream deduplicated to its identity keeps it beside the key. Kept only where
the key's FD closure named it, the total was dropped and its column rendered
nowhere (210839). -/
def dedupOn (rows : List (Nat × Nat)) : List (Nat × Nat) :=
  rows.foldl (fun acc r => if acc.any (·.1 == r.1) then acc else acc ++ [r]) []

theorem total_rides_any_dedup :
    dedupOn [(1, 2), (1, 2), (2, 2)] = [(1, 2), (2, 2)] := by
  decide

/-- A window over a select-grain aggregate is one value per the select's row,
not per its partition: `count(min(h)) over (partition by city order by
sum(h))` at `(city, big)` is 0 and 1 in city A, so `city` fixes no value of
it. Claimed one per city, a dedup grouped by the value and dropped it, and
FINAL paired the copies on the rest (72242, 31210). Rows are `(city, v0)`. -/
def runningCounts : List (Nat × Nat) := [(0, 0), (0, 1), (1, 1), (1, 2)]

theorem window_over_select_aggregate_claims_no_partition :
    ¬ runningCounts.all fun a => runningCounts.all fun b => a.1 != b.1 || a.2 == b.2 := by
  decide

/-- A window that orders no rows reads its whole partition: `min(c) over
(partition by city)` is one value per city, and keeps the FD (20114). Rows are
`(city, c)`. -/
def partitionRows : List (Nat × Nat) := [(0, 3), (0, 5), (1, 2)]

def partitionMin (k : Nat) : Nat :=
  ((partitionRows.filter (·.1 == k)).map (·.2)).foldl min 100

theorem unordered_window_is_partition_value :
    let out := partitionRows.map fun r => (r.1, partitionMin r.1)
    out.all fun a => out.all fun b => a.1 != b.1 || a.2 == b.2 := by
  decide

/-- A rowset's filtered key (`city ? c as v0`) is a component of its grain
and carries none of its own; an empty grain reads as a constant, which it is
not: Acer has a row per city. Read as one, rows joined to the rowset were not
deduped to the select's grain, and a rank over them counted each Acer tree
once per row (57199). Rows are `(species, v0)`. -/
def filteredKeyRows : List (Nat × Nat) := [(0, 0), (0, 1), (1, 0)]

def rankAbove (xs : List Nat) (v : Nat) : Nat := (xs.filter (· < v)).length + 1

theorem grainless_rowset_column_is_no_constant :
    (filteredKeyRows.map (·.2)).eraseDups.length = 2 ∧
      rankAbove [0, 0, 1] 1 = 3 ∧ rankAbove [0, 1] 1 = 2 := by
  decide

/-- `rank r.species over t.tree_form order by max(t.w0) by t.tree_form, t.w0,
r.species` under `equal join r.tree_form = t.tree_form`: `r.species` fixes
`t.tree_form` through the join, so the aggregate is grouped at `(r.species,
t.w0)` and holds no `tree_form`. Standing in for `r` beside `t`, it met `t`'s
rows on `t.w0` alone, and every form with that count came back for each
species: eight rows for five. Any group stands in for a rowset only holding
its join key beside the key's mate (277059). `r` is `(species, form)`, `t` is
`(form, w0)`. -/
def rSpeciesForm : List (Nat × Nat) := [(1, 1), (2, 1), (3, 2)]
def tFormCount : List (Nat × Nat) := [(1, 3), (1, 1), (2, 1)]

def joinedOnForm : List (Nat × Nat × Nat) :=
  rSpeciesForm.flatMap fun r =>
    (tFormCount.filter (·.1 == r.2)).map fun t => (r.1, t.1, t.2)

theorem stand_in_keeps_its_relation :
    let groups := (joinedOnForm.map fun x => (x.1, x.2.2)).eraseDups
    let onCount := groups.flatMap fun g =>
      (tFormCount.filter (·.2 == g.2)).map fun t => (g.1, t.1, g.2)
    joinedOnForm.eraseDups.length = 5 ∧ onCount.eraseDups.length = 8 ∧
      (3, 1, 1) ∈ onCount ∧ (3, 1, 1) ∉ joinedOnForm := by
  decide

/-- `with r as select city, species ? tree_form is null as v0` claims no
grain of its own, yet holds a row per `(city, v0)`. Read as the one row an
empty grain names, `r.v0` was a value of every barrier's keys: `max(t.w0) by
t.city where r.v0 is null` kept cities A and B, FINAL joined `r` back on the
city and skipped the WHERE, and A's Ulmus row returned (250095). `r` is
`(city, v0)`, 0 for NULL. -/
def rCityFiltered : List (Nat × Nat) := [(0, 4), (0, 0), (1, 0)]

theorem grainless_boundary_is_no_constant :
    let kept := rCityFiltered.filter (·.2 == 0)
    let cities := (kept.map (·.1)).eraseDups
    let rejoined := rCityFiltered.filter fun r => cities.contains r.1
    kept.length = 2 ∧ rejoined.length = 3 ∧ (0, 4) ∈ rejoined ∧ (0, 4) ∉ kept := by
  decide

/-- A column `r` holds one value on every row (`1 + 10 as v0`) is that value
or NULL on every joined row: NULL where `r` pads. -/
theorem padded_constant_is_value_or_null (i j c : Nat) (v : Option Nat)
    (rs ts : List Row) (h : ∀ r ∈ rs, col c r = v) :
    ∀ x ∈ fullJoin i j rs ts, rCol c x = v ∨ rCol c x = none := by
  intro x hx
  simp only [fullJoin, List.mem_append, List.mem_flatMap, List.mem_map] at hx
  rcases hx with ⟨r, hr, hx⟩ | ⟨t, _, rfl⟩
  · left
    split at hx
    · simp at hx
      simp [hx, rCol, h r hr]
    · simp at hx
      obtain ⟨_, _, rfl⟩ := hx
      simp [rCol, h r hr]
  · right
    rfl

/-- `r` holds Acer alone with `v0 = 11`; `t` holds Acer and Quercus. The
joined rows read `r.v0` as 11 and NULL, so `order by r.v0 nulls first` puts
Quercus first. Dropped from the ORDER BY as a constant of `r`, the rows came
in `t`'s order and the limit kept Acer (325328). -/
def rAcerConstant : List Row := [[some 1, some 11]]
def tAcerQuercus : List Row := [[some 1], [some 2]]

theorem padded_constant_orders_rows :
    (∀ r ∈ rAcerConstant, col 1 r = some 11) ∧
      (fullJoin 0 0 rAcerConstant tAcerQuercus).map (rCol 1) = [some 11, none] := by
  decide

/-- `r` at `species` with Tilia and Ulmus each counting 1 and no row of `t`;
`t` keyed by `tree_id`. On a row `t` holds, `t.tree_id` fixes the row; on the
two rows `r` alone holds, it is NULL, and `(t.tree_id, r.v0)` is `(NULL, 1)`
twice. A window over those rows claimed the shown tuples as its grain, so the
merge beside a `by *` total skipped the dedup and showed the tuple twice
(336500). -/
def rTwoAlone : List Row := [[some 3, some 1], [some 4, some 1]]
def tAcerTree : List Row := [[some 1, some 7]]

theorem padded_key_fixes_no_row :
    let shown := (fullJoin 0 0 rTwoAlone tAcerTree).map fun x => [tCol 1 x, rCol 1 x]
    shown.length = 3 ∧ shown.eraseDups.length = 2 ∧
      (shown.filter (· == [none, some 1])).length = 2 := by
  decide

end Rowsets
end Trilogy
