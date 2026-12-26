import Trilogy.Rollup

/-!
# The population a WHERE keeps, and the rows a select returns

The model is one stream of rows joining the grains a select reads, coarsest
first: the single row of `<*>`, then a coarse key (a city), then a fine key (a
tree) under it. Each part of a row may be missing: a city with no trees is a
row whose tree is missing, and with no city at all the stream is one row of
nothing (`stream`, `stream_ne_nil`). `select 1` therefore always has a row to
stand on.

**WHERE determines the input population.** It is checked once per row of the
stream (`kept`), so the parts of an `and` hold of one row, across grains
(`qualification_is_correlated`). It is three-valued: a condition that reads a
missing part is unknown, unless it absorbs NULL (`x is null`, `coalesce(x, 0)
= 0`, a CASE with an ELSE) and is pinned: beside a select's coarser key it is
defined on that key's row, and reads the missing part as NULL
(`Pred.pinned`, `pinned_needs_an_anchor`). `where x is null select city` keeps
the city with no trees; `where x is null select 1` over no records has no
anchor and keeps nothing. Unpinned, filling in a missing part never turns a
known answer into another (`eval_mono`), so a source whose records all fail
keeps what an empty source keeps (`nonqualifying_is_empty`); pinned, it can
(`pinned_is_not_monotone`). Pinned or not, a condition true with every part
missing is true of every row (`independent_truth_suffices`: `where true or
x > 100` keeps the row over no records).

**Aggregates read a population at their argument's grain.** An argument's
population is the distinct records of its grain among the kept rows
(`Arg.pop`). A scalar's grain is `<*>`, so its population is at most one row
(`scalar_aggregate_reads_one_row`): `count(1)` and `count(fun)` are 1 or 0,
`sum(1)` is 1 or NULL, `sum(fun)` 47 or NULL. Nothing tells a constant from a
column; the grain does.

**Result rows.**
- Keyless (`keyless`): a global aggregate is always one row
  (`aggregate_totality`, `empty_input_is_not_empty_output`); with none, a row
  only when the WHERE qualified one (`filtered_scalar_requires_qualification`,
  `unfiltered_scalar_is_one_row`). Its scalars are filled in either way
  (`scalar_availability`).
- Keys beside population-free items (`padded`: `select x, one`,
  `select x, count(x) by *`): each kept key with the items; with no key kept,
  one NULL-keyed row exactly when the items' row survives
  (`padded_survives_beside_total`, `padded_keys_are_kept`).
- Grouped (`grouped`: `select city, count(tree)`): one row per group the kept
  rows hold (`grouped_rows_are_groups`, `grouped_empty`), its aggregates over
  the group's rows. A city with no trees is a group when the WHERE keeps its
  row. An empty population is no group, a NULL key is one
  (`grouped_tells_empty_from_null_group`).
- Any columns (`completed`): keys, aggregates at the select's grain, totals,
  and scalars of them. One rule pads it and `padded` (`padded_is_completed`):
  with no group, a padded row stands beside a total, or beside a scalar where
  the WHERE kept a row, and its columns are evaluated like any row's, over NULL keys and
  empty groups (`padded_value_is_evaluated`, `padded_row_values`): beside
  `count(x) by *`, `coalesce(sum(x), 0)` is 0 and `x is null` is true. No
  field removes that row or changes a key (`completed_survives_beside_total`,
  `completed_same_keys`). A column that reads a key is of the key's row,
  whatever total it reads (`(count(x) by *) + x`), and stands no row.
- HAVING filters result rows (`having_filters_results`); a WHERE's results
  need not satisfy it (`where_admits_unsatisfying_value`).

**Storage independence.** A result reads only what each item is defined as.
A stored `<*>` root is defined by its value, so it reads as the literal; a
total may be read from a stored copy built over the whole stream, and the
planner reads that copy only where the WHERE keeps every row it was built
from (`Agg.read`, `cache_sound`). Every select is then the same with every
item computed (`storage_independence`, `padded_storage_independence`,
`grouped_storage_independence`). A total reads the WHERE's population, a
stored scalar holding the same number does not (`total_reads_population`).

Out of scope: a WHERE on a key with no join path to the select (the planner
refuses it), and predicates over grains not nested in one chain.

`none` is NULL, and unknown in `K`.
-/

namespace Trilogy
namespace Population

open Rollup (sqlSum sqlCount coalesce0)

/-! ## Three-valued conditions -/

/-- `none` is unknown. -/
abbrev K := Option Bool

def kand : K → K → K
  | some false, _ => some false
  | _, some false => some false
  | some true, some true => some true
  | _, _ => none

def kor : K → K → K
  | some true, _ => some true
  | _, some true => some true
  | some false, some false => some false
  | _, _ => none

/-- `b` is at least as known as `a`, and agrees where `a` is known. -/
def KLe (a b : K) : Prop := a = none ∨ a = b

theorem kand_mono {a a' b b' : K} (ha : KLe a a') (hb : KLe b b') :
    KLe (kand a b) (kand a' b') := by
  unfold KLe at *
  rcases a with _ | ⟨_ | _⟩ <;> rcases b with _ | ⟨_ | _⟩ <;> rcases a' with _ | ⟨_ | _⟩ <;>
    rcases b' with _ | ⟨_ | _⟩ <;> simp_all [kand]

theorem kor_mono {a a' b b' : K} (ha : KLe a a') (hb : KLe b b') :
    KLe (kor a b) (kor a' b') := by
  unfold KLe at *
  rcases a with _ | ⟨_ | _⟩ <;> rcases b with _ | ⟨_ | _⟩ <;> rcases a' with _ | ⟨_ | _⟩ <;>
    rcases b' with _ | ⟨_ | _⟩ <;> simp_all [kor]

theorem kand_true {a b : K} : kand a b = some true ↔ a = some true ∧ b = some true := by
  rcases a with _ | ⟨_ | _⟩ <;> rcases b with _ | ⟨_ | _⟩ <;> simp [kand]

/-! ## The stream -/

variable {C T : Type}

/-- A row: a coarse record and a fine one, either missing. -/
abbrev Row (C T : Type) := Option C × Option T

/-- A WHERE over the stream. `coarse` and `fine` read one part of the row.
Trilogy's `not p` is `coalesce(p, false) = false`, two-valued over a row's
values and pushed to the atoms by De Morgan, so it is an atom here, and
absorbs NULL like any other `coalesce`. `pinned` is a NULL-absorbing test
of the fine part at the select's coarse key. -/
inductive Pred (C T : Type) where
  | const (b : Bool)
  | coarse (f : C → K)
  | fine (f : T → K)
  | pinned (f : Option T → K)
  | and (p q : Pred C T)
  | or (p q : Pred C T)

/-- A condition reading a missing part is unknown; a pinned one is unknown
only where its anchor is missing too. -/
def Pred.eval : Pred C T → Row C T → K
  | .const b, _ => some b
  | .coarse f, (c, _) => c.bind f
  | .fine f, (_, t) => t.bind f
  | .pinned f, (some _, t) => f t
  | .pinned f, (none, t) => t.bind fun x => f (some x)
  | .and p q, r => kand (p.eval r) (q.eval r)
  | .or p q, r => kor (p.eval r) (q.eval r)

/-- A city's rows: one per tree, or one with the tree missing. -/
def cityRows [DecidableEq C] (parent : T → C) (ts : List T) (c : C) : List (Row C T) :=
  match ts.filter (fun t => decide (parent t = c)) with
  | [] => [(some c, none)]
  | t :: rest => (t :: rest).map fun t => (some c, some t)

/-- `<*> ⟕ city ⟕ tree`. -/
def stream [DecidableEq C] (parent : T → C) (cs : List C) (ts : List T) : List (Row C T) :=
  if cs.isEmpty then [(none, none)] else cs.flatMap (cityRows parent ts)

theorem cityRows_ne_nil [DecidableEq C] (parent : T → C) (ts : List T) (c : C) :
    cityRows parent ts c ≠ [] := by
  unfold cityRows; split <;> simp

theorem stream_ne_nil [DecidableEq C] (parent : T → C) (cs : List C) (ts : List T) :
    stream parent cs ts ≠ [] := by
  unfold stream
  cases cs with
  | nil => simp
  | cons c _ =>
    simp only [List.isEmpty_cons, Bool.false_eq_true, ↓reduceIte, List.flatMap_cons, ne_eq,
      List.append_eq_nil_iff, not_and]
    exact fun h => absurd h (cityRows_ne_nil parent ts c)

/-- The population: the rows the WHERE holds of. -/
def kept (p : Pred C T) (rows : List (Row C T)) : List (Row C T) :=
  rows.filter fun r => decide (p.eval r = some true)

/-- **Correlation**: the parts of an `and` hold of one row. -/
theorem qualification_is_correlated (p q : Pred C T) (rows : List (Row C T)) (r : Row C T) :
    r ∈ kept (.and p q) rows ↔ r ∈ rows ∧ p.eval r = some true ∧ q.eval r = some true := by
  simp [kept, Pred.eval, kand_true]

/-- `r'` fills in parts `r` is missing, and agrees on the rest. -/
def Refines (r r' : Row C T) : Prop :=
  (r.1 = none ∨ r.1 = r'.1) ∧ (r.2 = none ∨ r.2 = r'.2)

/-- No test in the condition is pinned. -/
def Pred.Unpinned : Pred C T → Prop
  | .pinned _ => False
  | .and p q | .or p q => p.Unpinned ∧ q.Unpinned
  | _ => True

/-- Unpinned, filling in a missing part never changes a known answer. -/
theorem eval_mono (p : Pred C T) (hu : p.Unpinned) {r r' : Row C T} (h : Refines r r') :
    KLe (p.eval r) (p.eval r') := by
  induction p with
  | pinned f => exact hu.elim
  | const b => exact Or.inr rfl
  | coarse f =>
    obtain ⟨c, t⟩ := r
    obtain ⟨c', t'⟩ := r'
    rcases h.1 with h1 | h1 <;> simp_all [Pred.eval, KLe]
  | fine f =>
    obtain ⟨c, t⟩ := r
    obtain ⟨c', t'⟩ := r'
    rcases h.2 with h2 | h2 <;> simp_all [Pred.eval, KLe]
  | and p q ihp ihq => exact kand_mono (ihp hu.1) (ihq hu.2)
  | or p q ihp ihq => exact kor_mono (ihp hu.1) (ihq hu.2)

theorem eval_true_mono (p : Pred C T) (hu : p.Unpinned) {r r' : Row C T} (h : Refines r r')
    (hp : p.eval r = some true) : p.eval r' = some true := by
  rcases eval_mono p hu h with e | e
  · rw [hp] at e; cases e
  · rw [← e, hp]

/-- **An independently true condition suffices**: true with every part
missing, it is true of every row. -/
theorem independent_truth_suffices (p : Pred C T) (h : p.eval (none, none) = some true)
    (r : Row C T) : p.eval r = some true := by
  have mono : ∀ q : Pred C T, KLe (q.eval (none, none)) (q.eval r) := by
    intro q
    induction q with
    | const b => exact Or.inr rfl
    | coarse f => exact Or.inl rfl
    | fine f => exact Or.inl rfl
    | pinned f => exact Or.inl rfl
    | and p q ihp ihq => exact kand_mono ihp ihq
    | or p q ihp ihq => exact kor_mono ihp ihq
  rcases mono p with e | e
  · rw [h] at e; cases e
  · rw [← e, h]

/-- With no anchor and no record a pinned test is unknown. -/
theorem pinned_needs_an_anchor (f : Option T → K) :
    (Pred.pinned f : Pred C T).eval (none, none) = none := rfl

/-- On a record a pinned test says what the unpinned one does. -/
theorem pinned_agrees_on_records (f : Option T → K) (c : Option C) (t : T) :
    (Pred.pinned f : Pred C T).eval (c, some t)
      = (Pred.fine fun x => f (some x) : Pred C T).eval (c, some t) := by
  cases c <;> rfl

/-- A tree filled in can fail the null test the city alone passed. -/
theorem pinned_is_not_monotone :
    ∃ (p : Pred Unit Unit) (r r' : Row Unit Unit),
      Refines r r' ∧ p.eval r = some true ∧ p.eval r' = some false :=
  ⟨.pinned fun t => some t.isNone, (some (), none), (some (), some ()),
    ⟨Or.inr rfl, Or.inl rfl⟩, rfl, rfl⟩

theorem true_or_holds (q : Pred C T) (r : Row C T) :
    (Pred.or (.const true) q).eval r = some true := by
  simp [Pred.eval, kor]

theorem cityRows_refines [DecidableEq C] (parent : T → C) (ts : List T) (c : C) :
    ∃ r' ∈ cityRows parent ts c, Refines (some c, none) r' := by
  unfold cityRows
  split
  · exact ⟨_, List.mem_singleton_self _, Or.inr rfl, Or.inr rfl⟩
  · rename_i t rest _
    exact ⟨(some c, some t), by simp, Or.inr rfl, Or.inl rfl⟩

/-- **What the planner asks for a keyless kept row**: with no tree kept, the
WHERE kept a row exactly when it holds of a city alone (`spine._keyless_condition`).
A city with trees brings one along (`eval_true_mono`), so no key is lost. -/
theorem keyless_kept_reads_the_city [DecidableEq C] (parent : T → C) (p : Pred C T)
    (hu : p.Unpinned) (cs : List C) (ts : List T) (hcs : cs ≠ [])
    (h : (kept p (stream parent cs ts)).filterMap (·.2) = []) :
    kept p (stream parent cs ts) ≠ [] ↔ ∃ c ∈ cs, p.eval (some c, none) = some true := by
  have hs : stream parent cs ts = cs.flatMap (cityRows parent ts) := by
    unfold stream; cases cs <;> simp_all
  constructor
  · intro hne
    obtain ⟨r, hr⟩ := List.exists_mem_of_ne_nil _ hne
    have hnone : r.2 = none := by
      have := List.filterMap_eq_nil_iff.mp h r hr
      exact this
    have hr' := hr
    simp only [kept, hs, List.mem_filter, List.mem_flatMap, decide_eq_true_eq] at hr'
    obtain ⟨⟨c, hc, hrc⟩, hp⟩ := hr'
    refine ⟨c, hc, ?_⟩
    have h1 : r.1 = some c := by
      unfold cityRows at hrc
      split at hrc
      · rw [List.mem_singleton] at hrc; rw [hrc]
      · obtain ⟨_, _, rfl⟩ := List.mem_map.mp hrc; rfl
    have : r = (some c, none) := Prod.ext h1 hnone
    rw [← this]; exact hp
  · rintro ⟨c, hc, hp⟩ he
    obtain ⟨r', hr', hrf⟩ := cityRows_refines parent ts c
    have : r' ∈ kept p (stream parent cs ts) := by
      simp only [kept, hs, List.mem_filter, List.mem_flatMap, decide_eq_true_eq]
      exact ⟨⟨c, hc, hr'⟩, eval_true_mono p hu hrf hp⟩
    rw [he] at this
    cases this

theorem cityRows_nil [DecidableEq C] (parent : T → C) (c : C) :
    cityRows parent [] c = [(some c, none)] := by
  simp [cityRows]

/-- **Nonqualifying is empty**: a source whose records all fail an unpinned WHERE
keeps what the same cities with no records keep. -/
theorem nonqualifying_is_empty [DecidableEq C] (parent : T → C) (p : Pred C T)
    (hu : p.Unpinned) (cs : List C) (ts : List T) (h : kept p (stream parent cs ts) = []) :
    kept p (stream parent cs []) = [] := by
  unfold stream at h ⊢
  cases hc : cs.isEmpty
  · simp only [hc, Bool.false_eq_true, ↓reduceIte] at h ⊢
    simp only [kept, List.filter_eq_nil_iff, decide_eq_true_eq, List.mem_flatMap] at h ⊢
    intro r ⟨c, hcs, hr⟩ hp
    rw [cityRows_nil, List.mem_singleton] at hr
    subst hr
    obtain ⟨r', hr', hrf⟩ := cityRows_refines parent ts c
    exact h r' ⟨c, hcs, hr'⟩ (eval_true_mono p hu hrf hp)
  · simp only [hc, ↓reduceIte] at h ⊢
    exact h

/-! ## Aggregates -/

/-- A value that reads no population. -/
inductive Scalar where
  | literal (v : Option Int)
  | stored (v : Option Int)

/-- A stored `<*>` root is defined by its value. -/
def Scalar.value : Scalar → Option Int
  | .literal v => v
  | .stored v => v

/-- An aggregate's argument, at its grain. -/
inductive Arg (C T : Type) where
  | scalar (s : Scalar)
  | coarse (f : C → Option Int)
  | fine (f : T → Option Int)

def dedup {α : Type} [DecidableEq α] (xs : List α) : List α :=
  xs.foldr (fun k acc => if k ∈ acc then acc else k :: acc) []

theorem mem_dedup {α : Type} [DecidableEq α] {x : α} {xs : List α} :
    x ∈ dedup xs ↔ x ∈ xs := by
  induction xs with
  | nil => simp [dedup]
  | cons y ys ih =>
    simp only [dedup, List.foldr_cons] at ih ⊢
    split
    · rename_i hy
      rw [ih, List.mem_cons]
      constructor
      · exact Or.inr
      · rintro (rfl | h)
        · exact ih.mp hy
        · exact h
    · rw [List.mem_cons, ih, List.mem_cons]

/-- The argument's population: the distinct records of its grain among the
rows. `<*>` has one record, present when any row is. -/
def Arg.pop [DecidableEq C] [DecidableEq T] : Arg C T → List (Row C T) → List (Option Int)
  | .scalar s, rows => if rows.isEmpty then [] else [s.value]
  | .coarse f, rows => (dedup (rows.filterMap (·.1))).map f
  | .fine f, rows => (dedup (rows.filterMap (·.2))).map f

theorem scalar_aggregate_reads_one_row [DecidableEq C] [DecidableEq T] (s : Scalar)
    (rows : List (Row C T)) : ((Arg.scalar s).pop rows).length ≤ 1 := by
  simp only [Arg.pop]; split <;> simp

structure Agg (C T : Type) where
  agg : List (Option Int) → Option Int
  arg : Arg C T

def Agg.over [DecidableEq C] [DecidableEq T] (a : Agg C T) (rows : List (Row C T)) :
    Option Int :=
  a.agg (a.arg.pop rows)

def cnt : List (Option Int) → Option Int := fun s => some (sqlCount s)

/-- How a total is sourced: computed, or a stored copy. -/
inductive Source where
  | compute
  | cache (v : Option Int)

/-- The planner reads a stored copy only where the WHERE keeps every row it
was built from. -/
def Agg.read [DecidableEq C] [DecidableEq T] (a : Agg C T) (src : Source)
    (all k : List (Row C T)) : Option Int :=
  match src with
  | .compute => a.over k
  | .cache v => if k = all then v else a.over k

/-- **A faithful copy reads as its definition.** -/
theorem cache_sound [DecidableEq C] [DecidableEq T] (a : Agg C T) (v : Option Int)
    (all k : List (Row C T)) (h : v = a.over all) :
    a.read (.cache v) all k = a.read .compute all k := by
  show (if k = all then v else a.over k) = a.over k
  split <;> simp_all

/-- A select column that reads no key: a total or a scalar. -/
inductive Item (C T : Type) where
  | total (a : Agg C T) (src : Source)
  | scalar (s : Scalar)

variable [DecidableEq C] [DecidableEq T]

def Item.isTotal : Item C T → Bool
  | .total _ _ => true
  | .scalar _ => false

def Item.value : Item C T → List (Row C T) → List (Row C T) → Option Int
  | .total a src, all, k => a.read src all k
  | .scalar s, _, _ => s.value

/-- The item with every copy recomputed and every stored value a literal. -/
def Item.computed : Item C T → Item C T
  | .total a _ => .total a .compute
  | .scalar s => .scalar (.literal s.value)

/-- A copy holds its definition over the whole stream. -/
def Item.Faithful (all : List (Row C T)) : Item C T → Prop
  | .total a (.cache v) => v = a.over all
  | _ => True

omit [DecidableEq C] [DecidableEq T] in
theorem Item.isTotal_computed (i : Item C T) : i.computed.isTotal = i.isTotal := by
  cases i <;> rfl

theorem Item.value_computed (i : Item C T) (all k : List (Row C T)) (h : i.Faithful all) :
    i.computed.value all k = i.value all k := by
  cases i with
  | total a src =>
    cases src with
    | compute => rfl
    | cache v => exact (cache_sound a v all k h).symm
  | scalar s => cases s <;> rfl

theorem map_value_computed (items : List (Item C T)) (all k : List (Row C T))
    (h : ∀ i ∈ items, i.Faithful all) :
    (items.map Item.computed).map (·.value all k) = items.map (·.value all k) := by
  rw [List.map_map]
  exact List.map_congr_left fun i hi => Item.value_computed i all k (h i hi)

omit [DecidableEq C] [DecidableEq T] in
theorem any_total_computed (items : List (Item C T)) :
    (items.map Item.computed).any Item.isTotal = items.any Item.isTotal := by
  simp [List.any_map, Function.comp_def, Item.isTotal_computed]

/-! ## Result rows -/

/-- A select with no keys. -/
def keyless (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T)) :
    List (List (Option Int)) :=
  if items.any Item.isTotal || !(kept p rows).isEmpty then
    [items.map (·.value rows (kept p rows))]
  else []

/-- **Aggregate totality**: a global aggregate is one row, whatever the WHERE
kept. -/
theorem aggregate_totality (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : items.any Item.isTotal) : (keyless items p rows).length = 1 := by
  simp [keyless, h]

theorem empty_input_is_not_empty_output (items : List (Item C T)) (p : Pred C T)
    (rows : List (Row C T)) (h : items.any Item.isTotal) : keyless items p rows ≠ [] := by
  intro e
  have := aggregate_totality items p rows h
  rw [e] at this
  cases this

/-- **Scalar availability**: the row carries every item's value. -/
theorem scalar_availability (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : items.any Item.isTotal) :
    keyless items p rows = [items.map (·.value rows (kept p rows))] := by
  simp [keyless, h]

/-- With no total, a select of scalars is a row exactly when the WHERE
qualified one. -/
theorem filtered_scalar_requires_qualification (items : List (Item C T)) (p : Pred C T)
    (rows : List (Row C T)) (h : items.any Item.isTotal = false) :
    keyless items p rows = [] ↔ kept p rows = [] := by
  unfold keyless
  cases hk : kept p rows <;> simp [h]

/-- With no WHERE, a select of scalars is one row, over any source. -/
theorem unfiltered_scalar_is_one_row (items : List (Item C T)) (parent : T → C)
    (cs : List C) (ts : List T) :
    (keyless items (.const true) (stream parent cs ts)).length = 1 := by
  have hk : kept (.const true) (stream parent cs ts) = stream parent cs ts := by
    simp [kept, Pred.eval]
  have hne := stream_ne_nil parent cs ts
  unfold keyless
  rw [hk]
  cases hs : stream parent cs ts with
  | nil => exact absurd hs hne
  | cons _ _ => simp

/-- **The result depends only on the population**, items held fixed. -/
theorem result_depends_on_kept (items : List (Item C T)) (p p' : Pred C T)
    (rows rows' : List (Row C T)) (hc : ∀ i ∈ items, i.computed = i)
    (h : kept p rows = kept p' rows') : keyless items p rows = keyless items p' rows' := by
  have hv : ∀ all all' k, items.map (·.value all k) = items.map (·.value all' k) := by
    intro all all' k
    refine List.map_congr_left fun i hi => ?_
    rw [← hc i hi]
    cases i <;> rfl
  unfold keyless
  rw [h, hv rows rows']

/-- A source whose records all fail returns what an empty one does. -/
theorem nonqualifying_returns_empty (items : List (Item C T)) (parent : T → C) (p : Pred C T)
    (hu : p.Unpinned) (cs : List C) (ts : List T) (hc : ∀ i ∈ items, i.computed = i)
    (h : kept p (stream parent cs ts) = []) :
    keyless items p (stream parent cs ts) = keyless items p (stream parent cs []) :=
  result_depends_on_kept items p p _ _ hc (h.trans (nonqualifying_is_empty parent p hu cs ts h).symm)

/-- **Storage independence**: a select reads the same with every item
computed. -/
theorem storage_independence (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : ∀ i ∈ items, i.Faithful rows) :
    keyless (items.map Item.computed) p rows = keyless items p rows := by
  unfold keyless
  rw [any_total_computed, map_value_computed items rows _ h]

/-- Keys beside items that read no key. -/
def padded {κ : Type} [DecidableEq κ] (key : Row C T → Option κ) (items : List (Item C T))
    (p : Pred C T) (rows : List (Row C T)) : List (Option κ × List (Option Int)) :=
  match dedup ((kept p rows).filterMap key) with
  | [] =>
    if !items.isEmpty && (items.any Item.isTotal || !(kept p rows).isEmpty) then
      [(none, items.map (·.value rows (kept p rows)))]
    else []
  | ks => ks.map fun k => (some k, items.map (·.value rows (kept p rows)))

/-- **Lossless selection**: beside a total, keys keep its row. -/
theorem padded_survives_beside_total {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : items.any Item.isTotal) : padded key items p rows ≠ [] := by
  have hne : items.isEmpty = false := by
    cases items with
    | nil => simp at h
    | cons _ _ => rfl
  unfold padded
  cases dedup ((kept p rows).filterMap key) with
  | nil => simp [h, hne]
  | cons _ _ => simp

/-- **Adding a field changes no row's key**, beside a total: no row goes and
none comes. `completed_same_keys` says it of any column. A key added beside a
bare aggregate is no such field: it changes what the aggregate groups by. -/
theorem adding_a_field_keeps_rows {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (items more : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : items.any Item.isTotal) :
    (padded key (items ++ more) p rows).map Prod.fst
      = (padded key items p rows).map Prod.fst := by
  have hne : items ≠ [] := by rintro rfl; simp at h
  unfold padded
  cases dedup ((kept p rows).filterMap key) with
  | nil => simp [List.any_append, h, hne]
  | cons _ _ => simp [List.map_map, Function.comp_def]

/-- A padded row's key is NULL or a kept row's: padding invents no key. -/
theorem padded_keys_are_kept {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T)) (k : κ)
    (h : some k ∈ (padded key items p rows).map Prod.fst) :
    ∃ r ∈ kept p rows, key r = some k := by
  unfold padded at h
  have hmem := fun k' (hk' : k' ∈ dedup ((kept p rows).filterMap key)) =>
    List.mem_filterMap.mp (mem_dedup.mp hk')
  revert h hmem
  cases dedup ((kept p rows).filterMap key) with
  | nil => intro h _; split at h <;> simp at h
  | cons k0 ks =>
    intro h hmem
    simp only [List.map_map, List.mem_map, Function.comp_apply, Option.some.injEq] at h
    obtain ⟨k', hk', rfl⟩ := h
    exact hmem k' hk'

theorem padded_storage_independence {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : ∀ i ∈ items, i.Faithful rows) :
    padded key (items.map Item.computed) p rows = padded key items p rows := by
  unfold padded
  simp only [any_total_computed, map_value_computed items rows _ h, List.isEmpty_map]

/-- Keys with aggregates at their grain: one row per group the kept rows
hold. -/
def grouped {κ : Type} [DecidableEq κ] (key : Row C T → Option κ) (aggs : List (Agg C T))
    (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T)) :
    List (κ × List (Option Int)) :=
  (dedup ((kept p rows).filterMap key)).map fun g =>
    (g, aggs.map (·.over ((kept p rows).filter fun r => decide (key r = some g)))
      ++ items.map (·.value rows (kept p rows)))

theorem grouped_rows_are_groups {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (aggs : List (Agg C T)) (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T)) :
    (grouped key aggs items p rows).map Prod.fst = dedup ((kept p rows).filterMap key) := by
  simp [grouped, List.map_map, Function.comp_def]

theorem grouped_empty {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (aggs : List (Agg C T)) (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : kept p rows = []) : grouped key aggs items p rows = [] := by
  simp [grouped, h, dedup]

theorem grouped_storage_independence {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (aggs : List (Agg C T)) (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : ∀ i ∈ items, i.Faithful rows) :
    grouped key aggs (items.map Item.computed) p rows = grouped key aggs items p rows := by
  simp only [grouped, map_value_computed items rows _ h]

/-! ### A select's columns as expressions

`padded` shows items alone and `grouped` has no row for an empty population.
A select may mix a key, aggregates at its grain, totals, and scalars of them
in one column (`coalesce(sum(x), 0)`, `x is null`, `(count(x) by *) + x`).
One rule gives every row's values, the padded one included: read the leaves,
then apply the expression. There a key is NULL and a group has no rows. -/

/-- A column of a select keyed by `κ`. -/
inductive Expr (C T κ : Type) where
  | key (f : κ → Option Int)
  | agg (a : Agg C T)
  | item (i : Item C T)
  | app (f : Option Int → Option Int → Option Int) (a b : Expr C T κ)

omit [DecidableEq C] [DecidableEq T] in
/-- The column reads totals and scalars alone: its grain is `<*>`, so it has a
value with no group. One that reads a key too is the key's row's. -/
def Expr.isSingle {κ : Type} : Expr C T κ → Bool
  | .item _ => true
  | .app _ a b => a.isSingle && b.isSingle
  | _ => false

omit [DecidableEq C] [DecidableEq T] in
/-- A `<*>` column that reads a total. -/
def Expr.isTotal {κ : Type} : Expr C T κ → Bool
  | .item i => i.isTotal
  | .app _ a b => a.isSingle && b.isSingle && (a.isTotal || b.isTotal)
  | _ => false

/-- A column's value on the row of key `k`, whose group is `g`. -/
def Expr.eval {κ : Type} (all k g : List (Row C T)) (at_ : Option κ) :
    Expr C T κ → Option Int
  | .key f => at_.bind f
  | .agg a => a.over g
  | .item i => i.value all k
  | .app f a b => f (a.eval all k g at_) (b.eval all k g at_)

/-- A keyed select: a row per group, and where there is none, one padded row
beside a total, or beside a scalar whose row the WHERE kept. -/
def completed {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (cols : List (Expr C T κ)) (p : Pred C T) (rows : List (Row C T)) :
    List (Option κ × List (Option Int)) :=
  match dedup ((kept p rows).filterMap key) with
  | [] =>
    if cols.any Expr.isTotal || (cols.any Expr.isSingle && !(kept p rows).isEmpty) then
      [(none, cols.map (·.eval rows (kept p rows) [] none))]
    else []
  | ks => ks.map fun g =>
      (some g, cols.map (·.eval rows (kept p rows)
        ((kept p rows).filter fun r => decide (key r = some g)) (some g)))

/-- **One padding rule**: a select of items is the same select written as
columns, its padded row included. -/
theorem padded_is_completed {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T)) :
    padded key items p rows = completed key (items.map .item) p rows := by
  unfold padded completed
  cases dedup ((kept p rows).filterMap key) with
  | nil =>
    cases items with
    | nil => simp
    | cons _ _ => simp [List.any_map, Function.comp_def, Expr.isTotal, Expr.isSingle, Expr.eval]
  | cons _ _ => simp [List.map_map, Function.comp_def, Expr.eval]

/-- **The padded row is evaluated, not blanked**: a column over leaves is the
expression of the leaves' padded values. -/
theorem padded_value_is_evaluated {κ : Type} (all k : List (Row C T))
    (f : Option Int → Option Int → Option Int) (a b : Expr C T κ) :
    (Expr.app f a b).eval all k [] none
      = f (a.eval all k [] none) (b.eval all k [] none) := rfl

/-- **Beside a total no field removes the row**: a key's value over the total
and a bare aggregate included. -/
theorem completed_survives_beside_total {κ : Type} [DecidableEq κ]
    (key : Row C T → Option κ) (cols more : List (Expr C T κ)) (p : Pred C T)
    (rows : List (Row C T)) (h : cols.any Expr.isTotal) :
    completed key (cols ++ more) p rows ≠ [] := by
  unfold completed
  cases dedup ((kept p rows).filterMap key) with
  | nil => simp [List.any_append, h]
  | cons _ _ => simp

/-- **A field added beside a total changes no key.** -/
theorem completed_same_keys {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (cols more : List (Expr C T κ)) (p : Pred C T) (rows : List (Row C T))
    (h : cols.any Expr.isTotal) :
    (completed key (cols ++ more) p rows).map Prod.fst
      = (completed key cols p rows).map Prod.fst := by
  unfold completed
  cases dedup ((kept p rows).filterMap key) with
  | nil => simp [List.any_append, h]
  | cons _ _ => simp [List.map_map, Function.comp_def]

/-- Where the WHERE keeps a group, `completed` is `grouped`. -/
theorem completed_is_grouped {κ : Type} [DecidableEq κ] (key : Row C T → Option κ)
    (aggs : List (Agg C T)) (items : List (Item C T)) (p : Pred C T) (rows : List (Row C T))
    (h : (kept p rows).filterMap key ≠ []) :
    completed key (aggs.map .agg ++ items.map .item) p rows
      = (grouped key aggs items p rows).map fun r => (some r.1, r.2) := by
  have hne : dedup ((kept p rows).filterMap key) ≠ [] := by
    obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil _ h
    exact List.ne_nil_of_mem (mem_dedup.mpr hx)
  unfold completed grouped
  cases hd : dedup ((kept p rows).filterMap key) with
  | nil => exact absurd hd hne
  | cons _ _ => simp [List.map_map, Function.comp_def, Expr.eval]

/-- HAVING filters the result rows. -/
def having {β : Type} (q : β → Bool) (out : List β) : List β := out.filter q

theorem having_filters_results {β : Type} (q : β → Bool) (out : List β) :
    ∀ r ∈ having q out, q r = true := by
  intro r hr
  exact (List.mem_filter.mp hr).2

/-! ## One grain: trees `(id, x)` under `<*>` -/

abbrev Tree := Nat × Option Int

def unit : Tree → Unit := fun _ => ()
def src (ts : List Tree) : List (Row Unit Tree) := stream unit [()] ts

def noRecords : List Tree := []
def nullX : List Tree := [(1, none)]
def x47 : List Tree := [(1, some 47)]
def x12 : List Tree := [(1, some 1), (2, some 2)]
def five : List Tree := [(1, some 101), (2, some 102), (3, some 103), (4, some 104), (5, some 105)]

def xGt (n : Int) : Pred Unit Tree := .fine fun t => t.2.map fun x => decide (x > n)
def xLt (n : Int) : Pred Unit Tree := .fine fun t => t.2.map fun x => decide (x < n)
def xIsNull : Pred Unit Tree := .fine fun t => some t.2.isNone
def xNotNull : Pred Unit Tree := .fine fun t => some t.2.isSome
/-- `not (x > n)`: an unknown comparison negates to true. -/
def xNotGt (n : Int) : Pred Unit Tree := .fine fun t => some (t.2.map (fun x => decide (x > n)) != some true)
def xEqX : Pred Unit Tree := .fine fun t => t.2.map fun x => decide (x = x)
def coalesceX0 : Pred Unit Tree := .fine fun t => some (decide (t.2.getD 0 = 0))
def yes : Pred Unit Tree := .const true
def no : Pred Unit Tree := .const false

def lit (v : Int) : Item Unit Tree := .scalar (.literal (some v))
def stored (v : Int) : Item Unit Tree := .scalar (.stored (some v))
def countX : Item Unit Tree := .total ⟨cnt, .fine (·.2)⟩ .compute
def countOf (s : Scalar) : Item Unit Tree := .total ⟨cnt, .scalar s⟩ .compute
def sumOf (s : Scalar) : Item Unit Tree := .total ⟨sqlSum, .scalar s⟩ .compute

/-- `select 1`, `where true`, `where x = x`, and the disjuncts, over no records. -/
example : keyless [lit 1] yes (src noRecords) = [[some 1]] := by decide
example : keyless [lit 1] xEqX (src noRecords) = [] := by decide
example : keyless [lit 1] (.or yes (xGt 100)) (src noRecords) = [[some 1]] := by decide
example : keyless [lit 1] (.or no (xGt 100)) (src noRecords) = [] := by decide
example : keyless [lit 1] (.or (xGt 100) (xLt 50)) (src noRecords) = [] := by decide

/-- `where x > 100 and x < 50` holds of no one record, though each part holds
of one. -/
example : keyless [lit 1] (.and (xGt 100) (xLt 50)) (src [(1, some 200), (2, some 10)]) = [] := by
  decide

/-- No records, one with `x` NULL, one with `x = 47`. -/
example : keyless [lit 1] xIsNull (src noRecords) = [] := by decide
example : keyless [lit 1] xIsNull (src nullX) = [[some 1]] := by decide
example : keyless [lit 1] xIsNull (src x47) = [] := by decide
example : keyless [lit 1] xNotNull (src noRecords) = [] := by decide
example : keyless [lit 1] xNotNull (src nullX) = [] := by decide
example : keyless [lit 1] xNotNull (src x47) = [[some 1]] := by decide
example : keyless [lit 1] coalesceX0 (src noRecords) = [] := by decide
example : keyless [lit 1] coalesceX0 (src nullX) = [[some 1]] := by decide
example : keyless [lit 1] coalesceX0 (src x47) = [] := by decide
example : keyless [lit 1] (.or yes xIsNull) (src noRecords) = [[some 1]] := by decide
example : keyless [lit 1] (.or yes xIsNull) (src nullX) = [[some 1]] := by decide
example : keyless [lit 1] (.or yes xIsNull) (src x47) = [[some 1]] := by decide

/-- `where not (x > 100)` keeps a record whose `x` is NULL, not a missing one. -/
example : keyless [lit 1] (xNotGt 100) (src nullX) = [[some 1]] := by decide
example : keyless [lit 1] (xNotGt 100) (src noRecords) = [] := by decide

/-- `where x > 100`, five qualifying records against none qualifying. -/
example : keyless [lit 1] (xGt 100) (src five) = [[some 1]] := by decide
example : keyless [lit 1] (xGt 100) (src x12) = [] := by decide
example : keyless [countOf (.literal (some 1))] (xGt 100) (src five) = [[some 1]] := by decide
example : keyless [countOf (.literal (some 1))] (xGt 100) (src x12) = [[some 0]] := by decide
example : keyless [sumOf (.literal (some 1))] (xGt 100) (src five) = [[some 1]] := by decide
example : keyless [sumOf (.literal (some 1))] (xGt 100) (src x12) = [[none]] := by decide
example : keyless [countX] (xGt 100) (src five) = [[some 5]] := by decide
example : keyless [countX] (xGt 100) (src x12) = [[some 0]] := by decide
example : keyless [lit 1, countX] (xGt 100) (src five) = [[some 1, some 5]] := by decide
example : keyless [lit 1, countX] (xGt 100) (src x12) = [[some 1, some 0]] := by decide
example : keyless [sumOf (.literal (some 1)), countX] (xGt 100) (src x12) = [[none, some 0]] := by
  decide

/-- A stored `fun = 47` aggregates as a scalar. -/
example : keyless [countOf (.stored (some 47))] yes (src five) = [[some 1]] := by decide
example : keyless [sumOf (.stored (some 47))] yes (src five) = [[some 47]] := by decide
example : keyless [countOf (.stored (some 47))] (xGt 1000) (src five) = [[some 0]] := by decide
example : keyless [sumOf (.stored (some 47))] (xGt 1000) (src five) = [[none]] := by decide

/-- `where fun > 50 select fun, count(fun)` with `fun = 47` is `(47, 0)`, a
row the WHERE's condition does not hold of, however `fun` is sourced. -/
theorem where_admits_unsatisfying_value :
    keyless [stored 47, countOf (.stored (some 47))] (.const (decide ((47 : Int) > 50))) (src x12)
      = [[some 47, some 0]] := by
  decide

example : keyless [lit 47, countOf (.literal (some 47))] (.const (decide ((47 : Int) > 50)))
    (src x12) = [[some 47, some 0]] := by decide

/-- `having fun > 50` drops that row. -/
example : having (fun r => decide (r.head? = some (some 47)) && decide ((47 : Int) > 50))
    (keyless [stored 47, countOf (.stored (some 47))] (.const false) (src x12)) = [] := by decide

/-- Keys beside scalars and totals: `select x, one`, `select x, through`,
`select x, count(x) by *`, over no records, and filtered. -/
def treeKey : Row Unit Tree → Option Nat := fun r => r.2.map (·.1)

example : padded treeKey [lit 1] yes (src noRecords) = [(none, [some 1])] := by decide
example : padded treeKey [stored 99] yes (src noRecords) = [(none, [some 99])] := by decide
example : padded treeKey [countX] yes (src noRecords) = [(none, [some 0])] := by decide
example : padded treeKey [stored 99] (xGt 100) (src noRecords) = [] := by decide
example : padded treeKey [countX] (xGt 100) (src x12) = [(none, [some 0])] := by decide

/-- `where fun_stored > 50 select x, fun_stored, count(x) by *` with
`fun_stored = 47`: the scalar is shown whatever its condition. -/
example : padded treeKey [stored 47, countX] (.const (decide ((47 : Int) > 50))) (src x12)
    = [(none, [some 47, some 0])] := by decide

/-- A HAVING reads the completed row: `having n = 0` keeps it, `having n > 0`
and `having x > 150` (NULL there) do not. -/
example : having (fun r => decide (r.2 = [some 0])) (padded treeKey [countX] (xGt 100) (src x12))
    = [(none, [some 0])] := by decide
example : having (fun r => r.1.isSome) (padded treeKey [countX] (xGt 100) (src x12)) = [] := by
  decide
example : padded treeKey [] yes (src noRecords) = [] := by decide
example : padded treeKey [lit 1] yes (src x12) = [(some 1, [some 1]), (some 2, [some 1])] := by
  decide

/-- An empty population is no group; one record with a NULL `x` is a group. -/
def xKey : Row Unit Tree → Option (Option Int) := fun r => r.2.map (·.2)

theorem grouped_tells_empty_from_null_group :
    grouped xKey [⟨cnt, .fine (·.2)⟩] [] yes (src noRecords) = []
    ∧ grouped xKey [⟨cnt, .fine (·.2)⟩] [] yes (src nullX) = [(none, [some 0])] := by
  decide

/-- Columns over the padded row, keyed by `x`: `x`, `x is null`,
`coalesce(x, -1)`, `count(id)`, `count(id) + 1`, `sum(x)`, `coalesce(sum(x), 0)`,
`(count(x) by *) + x`, beside `count(x) by *`. -/
def xCol : Expr Unit Tree (Option Int) := .key id
def ofBool (b : Bool) : Option Int := some (if b then 1 else 0)
def isNull (e : Expr Unit Tree (Option Int)) : Expr Unit Tree (Option Int) :=
  .app (fun a _ => ofBool a.isNone) e e
def orElse (e : Expr Unit Tree (Option Int)) (d : Int) : Expr Unit Tree (Option Int) :=
  .app (fun a b => a <|> b) e (.item (lit d))
def plus : Option Int → Option Int → Option Int
  | some a, some b => some (a + b)
  | _, _ => none
def countId : Expr Unit Tree (Option Int) := .agg ⟨cnt, .fine fun t => some t.1⟩
def sumX : Expr Unit Tree (Option Int) := .agg ⟨sqlSum, .fine (·.2)⟩

theorem padded_row_values :
    completed xKey [xCol, isNull xCol, orElse xCol (-1), countId,
        .app plus countId (.item (lit 1)), sumX, orElse sumX 0,
        .app plus (.item countX) xCol, .item countX] (xGt 100) (src x12)
      = [(none, [none, some 1, some (-1), some 0, some 1, none, some 0, none, some 0])] := by
  decide

/-- A row's value over a total is the row's, however it is written: beside no
total of its own there is no padded row. -/
example : completed xKey [xCol, .app plus (.item countX) xCol] (xGt 100) (src x12) = [] := by
  decide
example : completed xKey [xCol, .app plus (.item countX) (.item (lit 1))] (xGt 100) (src x12)
    = [(none, [none, some 1])] := by decide

/-- With neither a total nor a scalar there is no padded row; a scalar's
stands where the WHERE kept a row: `select x, count(id), 1`. -/
example : completed xKey [xCol, countId] (xGt 100) (src x12) = [] := by decide
example : completed xKey [xCol, countId] yes (src noRecords) = [] := by decide
example : completed xKey [xCol, countId, .item (lit 1)] yes (src noRecords)
    = [(none, [none, some 0, some 1])] := by decide
example : completed xKey [xCol, countId, .item (lit 1)] (xGt 100) (src x12) = [] := by decide

/-! ## Two grains: cities `1, 2, 3` with `pop` 10, 1, 20; trees
`(id, x, height, city)`, none in city 3 -/

abbrev Plant := Nat × Int × Option Int × Nat

def pop : Nat → Int
  | 1 => 10
  | 2 => 1
  | 3 => 20
  | _ => 0

def cities : List Nat := [1, 2, 3]
def plants : List Plant := [(1, 200, some 7, 1), (2, 5, some 8, 1), (3, 300, none, 2)]
def town : List (Row Nat Plant) := stream (fun t => t.2.2.2) cities plants

def popGt (n : Int) : Pred Nat Plant := .coarse fun c => some (decide (pop c > n))
def treeXGt (n : Int) : Pred Nat Plant := .fine fun t => some (decide (t.2.1 > n))
def treeXNotGt (n : Int) : Pred Nat Plant :=
  .pinned fun t => some ((t.map fun t => decide (t.2.1 > n)).getD false = false)

def countTree : Agg Nat Plant := ⟨cnt, .fine fun t => some t.1⟩
def countCity : Agg Nat Plant := ⟨cnt, .coarse fun c => some c⟩
def sumHeight : Agg Nat Plant := ⟨sqlSum, .fine (·.2.2.1)⟩
def coalescedHeight : Agg Nat Plant := ⟨fun s => some (coalesce0 (sqlSum s)), .fine (·.2.2.1)⟩
def cityKey : Row Nat Plant → Option Nat := (·.1)

/-- A WHERE on trees restricts cities, one on cities restricts trees, and the
parts of an `and` or an `or` hold of one tree and its own city. -/
example : keyless [.total countCity .compute] (treeXGt 100) town = [[some 2]] := by decide
example : keyless [.total countTree .compute] (popGt 5) town = [[some 2]] := by decide
example : keyless [.total countTree .compute] (.and (treeXGt 100) (popGt 5)) town
    = [[some 1]] := by decide
example : keyless [.total countTree .compute] (.or (treeXGt 100) (popGt 5)) town
    = [[some 3]] := by decide
example : keyless [.scalar (.literal (some 1)), .total countTree .compute]
    (.and (treeXGt 1000) (popGt 5)) town = [[some 1, some 0]] := by decide

/-- City 3, with no trees, is a group when the WHERE keeps its row. -/
example : grouped cityKey [countTree] [] (popGt 5) town = [(1, [some 2]), (3, [some 0])] := by
  decide
example : grouped cityKey [sumHeight] [] (popGt 5) town = [(1, [some 15]), (3, [none])] := by
  decide
example : grouped cityKey [coalescedHeight] [] (popGt 5) town
    = [(1, [some 15]), (3, [some 0])] := by decide
example : grouped cityKey [countTree] [] (treeXGt 100) town
    = [(1, [some 1]), (2, [some 1])] := by decide
example : grouped cityKey [countTree] [] (.or (treeXGt 100) (popGt 5)) town
    = [(1, [some 2]), (2, [some 1]), (3, [some 0])] := by decide
example : grouped cityKey [countTree] [] (popGt 100) town = [] := by decide
example : padded cityKey [.total countTree .compute] (popGt 100) town = [(none, [some 0])] := by
  decide

/-- `not (x > 100)` is its `coalesce` spelling: pinned to the city, it holds
where there is no tree. -/
example : grouped cityKey [countTree] [] (treeXNotGt 100) town
    = [(1, [some 1]), (3, [some 0])] := by decide

/-! ### NULL-absorbing tests pin to the city

A null test, a `coalesce` and a CASE are one rule, keys included: over city 3
each reads a NULL tree. Selecting the tree itself anchors nothing. -/

def xNull : Pred Nat Plant := .pinned fun t => some (t.map (·.2.1)).isNone
def xNotNullAt : Pred Nat Plant := .pinned fun t => some (t.map (·.2.1)).isSome
def xZero : Pred Nat Plant := .pinned fun t => some (decide ((t.map (·.2.1)).getD 0 = 0))
def heightNull : Pred Nat Plant := .pinned fun t => some (t.bind (·.2.2.1)).isNone
def treeNull : Pred Nat Plant := .pinned fun t => some t.isNone
def treeNotNull : Pred Nat Plant := .pinned fun t => some t.isSome
def countHeight : Agg Nat Plant := ⟨cnt, .fine (·.2.2.1)⟩
def treeId : Row Nat Plant → Option Nat := fun r => r.2.map (·.1)

/-- City 3 is kept and has no tree to select: a scalar beside the tree is one
row, a total over a literal counts it, and a kept tree leaves neither. -/
example : padded treeId [.scalar (.literal (some 1))] (popGt 15) town
    = [(none, [some 1])] := by decide
example : padded treeId [.total ⟨cnt, .scalar (.literal (some 1))⟩ .compute] (popGt 15) town
    = [(none, [some 1])] := by decide
example : padded treeId [.scalar (.literal (some 1))] (.or (popGt 15) (treeXGt 1000)) town
    = [(none, [some 1])] := by decide
example : padded treeId [.scalar (.literal (some 1))] (popGt 5) town
    = [(some 1, [some 1]), (some 2, [some 1])] := by decide
example : padded treeId [.scalar (.literal (some 1))] (popGt 100) town = [] := by decide

example : grouped cityKey [] [] xNull town = [(3, [])] := by decide
example : grouped cityKey [] [] xNotNullAt town = [(1, []), (2, [])] := by decide
example : grouped cityKey [] [] xZero town = [(3, [])] := by decide
example : grouped cityKey [] [] heightNull town = [(2, []), (3, [])] := by decide
example : grouped cityKey [] [] treeNull town = [(3, [])] := by decide
example : grouped cityKey [] [] treeNotNull town = [(1, []), (2, [])] := by decide
example : grouped cityKey [] [] (.and treeNotNull heightNull) town = [(2, [])] := by decide
example : grouped cityKey [] [] (.and treeNotNull xNull) town = [] := by decide
example : grouped treeId [] [] heightNull town = [(3, [])] := by decide
example : grouped treeId [] [] treeNull town = [] := by decide
example : grouped cityKey [countTree] [] xNull town = [(3, [some 0])] := by decide
example : grouped cityKey [countTree] [] heightNull town = [(2, [some 1]), (3, [some 0])] := by
  decide
example : grouped cityKey [countHeight] [] heightNull town
    = [(2, [some 0]), (3, [some 0])] := by decide
example : grouped cityKey [countTree] [] (.or xNull (popGt 5)) town
    = [(1, [some 2]), (3, [some 0])] := by decide

/-- An aggregate's argument population pins as a selection of it does. -/
example : keyless [.total countCity .compute] xNull town = [[some 1]] := by decide
example : keyless [.total countCity .compute] heightNull town = [[some 2]] := by decide
example : keyless [.total countTree .compute] heightNull town = [[some 1]] := by decide

/-- A stored copy of `count(tree) by *` is read with no WHERE and recomputed
under one; a stored scalar holding the same 3 is not. -/
def storedTotal : Item Nat Plant := .total countTree (.cache (some 3))

theorem total_reads_population :
    keyless [storedTotal] (.const true) town = [[some 3]]
    ∧ keyless [storedTotal] (popGt 5) town = [[some 2]]
    ∧ keyless [storedTotal] (popGt 100) town = [[some 0]]
    ∧ keyless [.scalar (.stored (some 3)), .total countTree .compute] (popGt 5) town
      = [[some 3, some 2]] := by
  decide

end Population
end Trilogy
