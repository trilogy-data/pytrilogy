import Trilogy.Agg
import Trilogy.Functions

/-!
# Aggregate resolution from a summary table

A summary datasource stores one aggregate value per group of its grain `g`.
A query asks for that aggregate at a target grain under a WHERE. Both the
filter and the target group are read off the summary's own grain whenever
their columns are grain keys or properties of them. Then each is a predicate
`q : κ → Bool` on the summary key: `q k := p k && t k == τ`, one target group
`τ` at a time. The rolled-up answer re-aggregates the summary rows `q` keeps;
the direct answer aggregates the base rows `q ∘ g` keeps.

The planner's rule is the satisfiability theorem below: when the aggregate
re-aggregates (`sum` and `count` by `sum`, `min` and `max` by themselves) and
every filter and target column is evaluable on the summary's grain, the
summary answers. The target grain may
be empty (a grand total) and the aggregate may be a component of a larger
demand (`count(x) by k` inside a window): neither changes `q`.

`none` is NULL. SQL `SUM` skips NULLs and is NULL over no non-NULL input;
`COUNT` is never NULL.
-/

namespace Trilogy
namespace Rollup

variable {α κ : Type} [DecidableEq κ]

/-- SQL `SUM`. -/
def sqlSum (xs : List (Option Int)) : Option Int :=
  if xs.all (·.isNone) then none else some (xs.map (·.getD 0)).sum

/-- SQL `COUNT(x)`: the non-NULL inputs. -/
def sqlCount (xs : List (Option Int)) : Int := xs.countP (·.isSome)

def coalesce0 : Option Int → Int
  | none => 0
  | some x => x

/-- The groups a GROUP BY emits: keys holding at least one row. -/
def groups (g : α → κ) (ks : List κ) (rows : List α) : List κ :=
  ks.filter (fun k => !(slice g k rows).isEmpty)

/-- The summary column `agg` stores, read under the key predicate `q`. -/
def stored (g : α → κ) (ks : List κ) (rows : List α)
    (agg : List α → Option Int) (q : κ → Bool) : List (Option Int) :=
  ((groups g ks rows).filter q).map (fun k => agg (slice g k rows))

def keep (g : α → κ) (q : κ → Bool) (rows : List α) : List α :=
  rows.filter (fun r => q (g r))

def sumAgg (v : α → Option Int) (s : List α) : Option Int := sqlSum (s.map v)

def countAgg (v : α → Option Int) (s : List α) : Option Int :=
  some (sqlCount (s.map v))

theorem all_none_iff (xs : List (Option Int)) :
    xs.all (·.isNone) = true ↔ ∀ x ∈ xs, x = none := by
  simp [List.all_eq_true, Option.isNone_iff_eq_none]

theorem sqlSum_none_iff (xs : List (Option Int)) :
    sqlSum xs = none ↔ ∀ x ∈ xs, x = none := by
  unfold sqlSum
  split
  · next h => exact ⟨fun _ => (all_none_iff xs).mp h, fun _ => rfl⟩
  · next h => exact ⟨fun e => absurd e (by simp), fun hn => absurd ((all_none_iff xs).mpr hn) h⟩

theorem tot_all_none (xs : List (Option Int)) (h : ∀ x ∈ xs, x = none) :
    (xs.map (·.getD 0)).sum = 0 := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.map_cons, List.sum_cons]
    rw [h x (List.mem_cons_self ..), ih (fun y hy => h y (List.mem_cons_of_mem _ hy))]
    rfl

theorem coalesce0_sqlSum (xs : List (Option Int)) :
    coalesce0 (sqlSum xs) = (xs.map (·.getD 0)).sum := by
  unfold sqlSum
  split
  · next h => rw [tot_all_none xs ((all_none_iff xs).mp h)]; rfl
  · rfl

theorem sqlSum_eq_of (xs ys : List (Option Int))
    (hn : (∀ x ∈ xs, x = none) ↔ (∀ y ∈ ys, y = none))
    (ht : (xs.map (·.getD 0)).sum = (ys.map (·.getD 0)).sum) :
    sqlSum xs = sqlSum ys := by
  have e : xs.all (·.isNone) = ys.all (·.isNone) :=
    Bool.eq_iff_iff.mpr (by rw [all_none_iff, all_none_iff]; exact hn)
  unfold sqlSum
  rw [e, ht]

theorem slice_keep (g : α → κ) (q : κ → Bool) (k : κ) (rows : List α) :
    slice g k (keep g q rows) = if q k then slice g k rows else [] := by
  induction rows with
  | nil => simp [slice, keep]
  | cons r rs ih =>
    simp only [slice, keep] at *
    by_cases hk : g r = k
    · subst hk
      by_cases hq : q (g r) <;> simp [hq, ih]
    · by_cases hq : q (g r) <;> simp [hq, hk, ih]

/-- Every stored value, unfiltered. -/
def storedAll (g : α → κ) (ks : List κ) (rows : List α)
    (agg : List α → Option Int) : List (Option Int) :=
  (groups g ks rows).map (fun k => agg (slice g k rows))

/-- Reading the summary under `q` is the summary of the rows `q` keeps: the
filter can go on the summary scan. -/
theorem stored_keep (g : α → κ) (ks : List κ) (rows : List α)
    (agg : List α → Option Int) (q : κ → Bool) :
    stored g ks rows agg q = storedAll g ks (keep g q rows) agg := by
  induction ks with
  | nil => rfl
  | cons k ks ih =>
    simp only [stored, storedAll, groups, List.filter_cons, slice_keep] at *
    by_cases hq : q k <;> by_cases he : (slice g k rows).isEmpty <;> simp_all

theorem sum_groups_eq_sum (g : α → κ) (rows : List α) (f : κ → Int)
    (hf : ∀ k, slice g k rows = [] → f k = 0) (ks : List κ) :
    ((groups g ks rows).map f).sum = (ks.map f).sum := by
  induction ks with
  | nil => rfl
  | cons k ks ih =>
    by_cases he : slice g k rows = []
    · simp [groups, he, hf k he] at *; exact ih
    · simp [groups, he] at *; rw [ih]

theorem mem_slice_self (g : α → κ) (r : α) (rows : List α) (hr : r ∈ rows) :
    r ∈ slice g (g r) rows := by
  simp [slice, hr]

theorem slice_sub (g : α → κ) (k : κ) (rows : List α) {r : α}
    (hr : r ∈ slice g k rows) : r ∈ rows := (List.mem_filter.mp hr).1

theorem mem_groups (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (r : α) (hr : r ∈ rows) :
    g r ∈ groups g ks rows := by
  refine List.mem_filter.mpr ⟨hcov r hr, ?_⟩
  have hm := mem_slice_self g r rows hr
  cases hs : slice g (g r) rows with
  | nil => rw [hs] at hm; cases hm
  | cons _ _ => rfl

theorem stored_all_none_iff (g : α → κ) (ks : List κ) (rows : List α)
    (v : α → Option Int) (hcov : ∀ r ∈ rows, g r ∈ ks) :
    (∀ x ∈ storedAll g ks rows (sumAgg v), x = none) ↔
      (∀ x ∈ rows.map v, x = none) := by
  simp only [storedAll, List.mem_map, forall_exists_index, and_imp,
    forall_apply_eq_imp_iff₂, sumAgg]
  constructor
  · intro h r hr
    have := (sqlSum_none_iff _).mp (h (g r) (mem_groups g ks rows hcov r hr))
    exact this (v r) (List.mem_map_of_mem (mem_slice_self g r rows hr))
  · intro h k _
    apply (sqlSum_none_iff _).mpr
    intro x hx
    obtain ⟨r, hr, rfl⟩ := List.mem_map.mp hx
    exact h r (slice_sub g k rows hr)

theorem sumBy_map_getD (v : α → Option Int) (rows : List α) :
    sumBy (fun r => (v r).getD 0) rows = ((rows.map v).map (·.getD 0)).sum := by
  simp [sumBy, Function.comp_def]

/-- The summary's group totals, re-summed, are the base rows' total. -/
theorem tot_stored_sum (g : α → κ) (ks : List κ) (hnd : ks.Nodup) (rows : List α)
    (v : α → Option Int) (hcov : ∀ r ∈ rows, g r ∈ ks) :
    ((storedAll g ks rows (sumAgg v)).map (·.getD 0)).sum =
      ((rows.map v).map (·.getD 0)).sum := by
  have hrw : ∀ k, (sumAgg v (slice g k rows)).getD 0 =
      sumBy (fun r => (v r).getD 0) (slice g k rows) := by
    intro k
    rw [sumBy_map_getD, ← coalesce0_sqlSum]
    unfold sumAgg
    cases sqlSum ((slice g k rows).map v) <;> rfl
  simp only [storedAll, List.map_map, Function.comp_def, hrw]
  rw [sum_groups_eq_sum g rows _ (fun k he => by simp [he, sumBy]) ks,
    Agg.sum_partition g _ ks hnd rows hcov, sumBy_map_getD]
  simp [Function.comp_def]

/-- **SUM rolls up.** Re-summing a summary's per-group sums under any
predicate on its grain is the filtered sum over the base rows, NULLs and the
empty answer included. -/
theorem Rollup.sum_exact (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) :
    sqlSum (stored g ks rows (sumAgg v) q) = sumAgg v (keep g q rows) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  rw [stored_keep]
  exact sqlSum_eq_of _ _ (stored_all_none_iff g ks _ v hcov')
    (tot_stored_sum g ks hnd _ v hcov')

theorem count_as_sumBy (v : α → Option Int) (rows : List α) :
    sqlCount (rows.map v) = sumBy (fun r => if (v r).isSome then 1 else 0) rows := by
  simp only [sqlCount, sumBy, List.countP_map]
  induction rows with
  | nil => simp
  | cons r rs ih =>
    simp only [List.countP_cons, List.map_cons, List.sum_cons]
    by_cases h : (v r).isSome <;> simp [h, Function.comp_apply] at ih ⊢ <;> omega

/-- **COUNT rolls up through `coalesce(sum(n), 0)`.** -/
theorem Rollup.count_coalesce (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) :
    coalesce0 (sqlSum (stored g ks rows (countAgg v) q)) =
      sqlCount ((keep g q rows).map v) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  rw [stored_keep, coalesce0_sqlSum]
  simp only [storedAll, countAgg, List.map_map, Function.comp_def, Option.getD_some]
  rw [sum_groups_eq_sum _ _ _ (fun k he => by simp [he, sqlCount]) ks]
  simp only [count_as_sumBy]
  exact Agg.sum_partition g _ ks hnd _ hcov'

theorem storedAll_nil_iff (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (agg : List α → Option Int) :
    storedAll g ks rows agg = [] ↔ rows = [] := by
  constructor
  · intro h
    cases rows with
    | nil => rfl
    | cons r rs =>
      exfalso
      have hg := mem_groups g ks (r :: rs) hcov r (List.mem_cons_self ..)
      have hm : agg (slice g (g r) (r :: rs)) ∈ storedAll g ks (r :: rs) agg :=
        List.mem_map_of_mem hg
      rw [h] at hm
      cases hm
  · intro h
    subst h
    simp [storedAll, groups, slice]

/-- A target group the base rows reach gets the exact count from a bare
`sum(n)`: GROUP BY never emits an empty group. -/
theorem Rollup.count_group (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) (hne : keep g q rows ≠ []) :
    sqlSum (stored g ks rows (countAgg v) q) =
      some (sqlCount ((keep g q rows).map v)) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  have hc := Rollup.count_coalesce g ks hnd rows hcov v q
  rw [stored_keep] at hc ⊢
  have hs : storedAll g ks (keep g q rows) (countAgg v) ≠ [] :=
    fun e => hne ((storedAll_nil_iff g ks _ hcov' _).mp e)
  have hn : sqlSum (storedAll g ks (keep g q rows) (countAgg v)) ≠ none := by
    intro e
    obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil _ hs
    have := (sqlSum_none_iff _).mp e x hx
    simp only [storedAll, countAgg, List.mem_map] at hx
    obtain ⟨_, _, rfl⟩ := hx
    cases this
  revert hc hn
  cases sqlSum (storedAll g ks (keep g q rows) (countAgg v)) <;> simp [coalesce0]

/-- A grand total under Trilogy's rule that a group formed from no rows is
no row (`HAVING count(*) > 0`): present only when it read a row. -/
def total {β : Type} (read : List β) (x : Option Int) : Option (Option Int) :=
  if read = [] then none else some x

/-- **A COUNT grand total rolls up**, row presence included, once the re-sum
carries the same no-rows guard as the direct aggregate. -/
theorem Rollup.grand_total_count (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) :
    total (stored g ks rows (countAgg v) q) (sqlSum (stored g ks rows (countAgg v) q)) =
      total (keep g q rows) (countAgg v (keep g q rows)) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  by_cases hk : keep g q rows = []
  · have hs : stored g ks rows (countAgg v) q = [] := by
      rw [stored_keep]; exact (storedAll_nil_iff g ks _ hcov' _).mpr hk
    simp [total, hs, hk]
  · have hs : stored g ks rows (countAgg v) q ≠ [] := by
      rw [stored_keep]; exact fun e => hk ((storedAll_nil_iff g ks _ hcov' _).mp e)
    simp [total, hs, hk, Rollup.count_group g ks hnd rows hcov v q hk, countAgg]

theorem Rollup.grand_total_sum (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) :
    total (stored g ks rows (sumAgg v) q) (sqlSum (stored g ks rows (sumAgg v) q)) =
      total (keep g q rows) (sumAgg v (keep g q rows)) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  have he : stored g ks rows (sumAgg v) q = [] ↔ keep g q rows = [] := by
    rw [stored_keep]; exact storedAll_nil_iff g ks _ hcov' _
  simp only [total, he, Rollup.sum_exact g ks hnd rows hcov v q]

/-- Without the guard, a grand total that matches no row differs: COUNT reads
no row, a bare `sum(n)` over the summary reads one NULL. -/
theorem Rollup.bare_sum_of_count_null :
    sqlSum (stored (fun r : Nat × Nat => r.1) [1] [(1, 7)] (countAgg (fun r => some r.2))
        (fun _ => false)) = none ∧
      total (keep (fun r : Nat × Nat => r.1) (fun _ => false) [(1, 7)]) (some 0) = none := by
  decide

/-- A filter on a column the summary's grain does not determine cannot be
read off the summary: no key predicate gives the count of `d = 1`. -/
theorem Rollup.finer_filter_unservable :
    ¬ ∃ q : Nat → Bool,
      coalesce0 (sqlSum (stored (fun r : Nat × Nat => r.1) [1] [(1, 1), (1, 2)]
          (countAgg (fun r => some r.2)) q)) =
        sqlCount (([(1, 1), (1, 2)].filter (fun r : Nat × Nat => r.2 == 1)).map
          (fun r => some r.2)) := by
  rintro ⟨q, h⟩
  cases hq : q 1 <;> simp_all [stored, groups, slice, countAgg, sqlSum, sqlCount,
    coalesce0]

/-- COUNT DISTINCT does not re-aggregate: one value in two groups. -/
theorem Rollup.count_distinct_not_additive :
    let rows : List (Nat × Nat) := [(1, 5), (2, 5)]
    let distinct (s : List (Nat × Nat)) : Nat := (s.map (·.2)).eraseDups.length
    ((([1, 2] : List Nat).map (fun k => distinct (slice (·.1) k rows))).sum) ≠
      distinct rows := by
  decide

/-! ## MIN and MAX

`min` and `max` re-aggregate with themselves. They are idempotent, so unlike
`sum` they need no `Nodup` on the summary's keys: a value read twice changes
nothing. `bool_and` and `bool_or` are `min` and `max` over `false < true`. -/

/-- SQL `MIN`: skips NULLs, NULL over no non-NULL input. -/
def optMin : Option Int → Option Int → Option Int
  | none, y => y
  | x, none => x
  | some a, some b => some (min a b)

def sqlMin (xs : List (Option Int)) : Option Int := xs.foldr optMin none

def minAgg (v : α → Option Int) (s : List α) : Option Int := sqlMin (s.map v)

theorem sqlMin_none_iff (xs : List (Option Int)) :
    sqlMin xs = none ↔ ∀ x ∈ xs, x = none := by
  induction xs with
  | nil => simp [sqlMin]
  | cons x xs ih =>
    simp only [sqlMin, List.foldr_cons, List.mem_cons, forall_eq_or_imp] at *
    rw [← ih]
    cases x <;> cases List.foldr optMin none xs <;> simp [optMin]

theorem sqlMin_some (xs : List (Option Int)) (m : Int) (h : sqlMin xs = some m) :
    some m ∈ xs ∧ ∀ a, some a ∈ xs → m ≤ a := by
  induction xs generalizing m with
  | nil => simp [sqlMin] at h
  | cons x xs ih =>
    simp only [sqlMin, List.foldr_cons] at h
    cases x with
    | none =>
      obtain ⟨hm, hb⟩ := ih m h
      exact ⟨List.mem_cons_of_mem _ hm, fun a ha => by
        cases List.mem_cons.mp ha with
        | inl e => cases e
        | inr e => exact hb a e⟩
    | some a =>
      cases hs : List.foldr optMin none xs with
      | none =>
        rw [hs] at h
        simp only [optMin, Option.some.injEq] at h
        subst h
        have hn := (sqlMin_none_iff xs).mp hs
        refine ⟨List.mem_cons_self .., fun b hb => ?_⟩
        cases List.mem_cons.mp hb with
        | inl e => cases e; exact Int.le_refl _
        | inr e => cases hn _ e
      | some n =>
        rw [hs] at h
        simp only [optMin, Option.some.injEq] at h
        subst h
        obtain ⟨hn, hb⟩ := ih n hs
        refine ⟨?_, fun b hb' => ?_⟩
        · rw [Int.min_def]
          split
          · exact List.mem_cons_self ..
          · exact List.mem_cons_of_mem _ hn
        · cases List.mem_cons.mp hb' with
          | inl e => cases e; exact Int.min_le_left _ _
          | inr e => exact Int.le_trans (Int.min_le_right _ _) (hb b e)

theorem sqlMin_le (xs : List (Option Int)) (a : Int) (ha : some a ∈ xs) :
    ∃ m, sqlMin xs = some m ∧ m ≤ a := by
  cases h : sqlMin xs with
  | none => cases (sqlMin_none_iff xs).mp h _ ha
  | some m => exact ⟨m, rfl, (sqlMin_some xs m h).2 a ha⟩

/-- Two lists whose every value is bounded below by a value of the other have
the same `MIN`, the NULL answer included. -/
theorem sqlMin_eq_of (xs ys : List (Option Int))
    (hxy : ∀ a, some a ∈ xs → ∃ b, some b ∈ ys ∧ b ≤ a)
    (hyx : ∀ b, some b ∈ ys → ∃ a, some a ∈ xs ∧ a ≤ b) :
    sqlMin xs = sqlMin ys := by
  cases hx : sqlMin xs with
  | none =>
    cases hy : sqlMin ys with
    | none => rfl
    | some n =>
      obtain ⟨a, ha, _⟩ := hyx n (sqlMin_some ys n hy).1
      cases (sqlMin_none_iff xs).mp hx _ ha
  | some m =>
    obtain ⟨b, hb, hbm⟩ := hxy m (sqlMin_some xs m hx).1
    obtain ⟨n, hy, hnb⟩ := sqlMin_le ys b hb
    obtain ⟨a, ha, han⟩ := hyx n (sqlMin_some ys n hy).1
    have hma := (sqlMin_some xs m hx).2 a ha
    rw [hy]
    congr 1
    omega

/-- **MIN rolls up.** The `MIN` of a summary's per-group minimums under any
predicate on its grain is the filtered `MIN` over the base rows. -/
theorem Rollup.min_exact (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (q : κ → Bool) :
    sqlMin (stored g ks rows (minAgg v) q) = minAgg v (keep g q rows) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  rw [stored_keep]
  apply sqlMin_eq_of
  · intro a ha
    obtain ⟨k, _, hk⟩ := List.mem_map.mp ha
    obtain ⟨r, hr, hv⟩ := List.mem_map.mp (sqlMin_some _ a hk).1
    exact ⟨a, List.mem_map.mpr ⟨r, slice_sub g k _ hr, hv⟩, Int.le_refl _⟩
  · intro a ha
    obtain ⟨r, hr, hv⟩ := List.mem_map.mp ha
    have hs : some a ∈ (slice g (g r) (keep g q rows)).map v :=
      List.mem_map.mpr ⟨r, mem_slice_self g r _ hr, hv⟩
    obtain ⟨m, hm, hle⟩ := sqlMin_le _ a hs
    exact ⟨m, List.mem_map.mpr ⟨g r, mem_groups g ks _ hcov' r hr, hm⟩, hle⟩

def negOpt : Option Int → Option Int := Option.map (fun a => -a)

theorem negOpt_negOpt (x : Option Int) : negOpt (negOpt x) = x := by
  cases x <;> simp [negOpt]

/-- SQL `MAX`, as the negated `MIN` of the negated values. -/
def sqlMax (xs : List (Option Int)) : Option Int := negOpt (sqlMin (xs.map negOpt))

def maxAgg (v : α → Option Int) (s : List α) : Option Int := sqlMax (s.map v)

theorem negOpt_maxAgg (v : α → Option Int) (s : List α) :
    negOpt (maxAgg v s) = minAgg (fun r => negOpt (v r)) s := by
  simp [maxAgg, sqlMax, minAgg, negOpt_negOpt, List.map_map, Function.comp_def]

/-- **MAX rolls up**, by `Rollup.min_exact` on the negated values. -/
theorem Rollup.max_exact (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (q : κ → Bool) :
    sqlMax (stored g ks rows (maxAgg v) q) = maxAgg v (keep g q rows) := by
  have hneg : (stored g ks rows (maxAgg v) q).map negOpt =
      stored g ks rows (minAgg (fun r => negOpt (v r))) q := by
    simp only [stored, List.map_map, Function.comp_def, negOpt_maxAgg]
  rw [sqlMax, hneg, Rollup.min_exact g ks rows hcov, ← negOpt_maxAgg, negOpt_negOpt]

theorem Rollup.grand_total_min (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (q : κ → Bool) :
    total (stored g ks rows (minAgg v) q) (sqlMin (stored g ks rows (minAgg v) q)) =
      total (keep g q rows) (minAgg v (keep g q rows)) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  have he : stored g ks rows (minAgg v) q = [] ↔ keep g q rows = [] := by
    rw [stored_keep]; exact storedAll_nil_iff g ks _ hcov' _
  simp only [total, he, Rollup.min_exact g ks rows hcov v q]

theorem Rollup.grand_total_max (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (q : κ → Bool) :
    total (stored g ks rows (maxAgg v) q) (sqlMax (stored g ks rows (maxAgg v) q)) =
      total (keep g q rows) (maxAgg v (keep g q rows)) := by
  have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
    fun r hr => hcov r (List.mem_filter.mp hr).1
  have he : stored g ks rows (maxAgg v) q = [] ↔ keep g q rows = [] := by
    rw [stored_keep]; exact storedAll_nil_iff g ks _ hcov' _
  simp only [total, he, Rollup.max_exact g ks rows hcov v q]

/-- AVG does not re-aggregate: the average of per-group averages weighs each
group once, whatever its row count. -/
theorem Rollup.avg_not_rollable :
    let avg (xs : List Int) : Int := xs.sum / xs.length
    avg [avg [0], avg [6, 6]] ≠ avg [0, 6, 6] := by
  decide

/-! ## Re-aggregating partials within a query

A query that asks for one aggregate at several grains needs its rows grouped
once. A GROUP BY at grain `g` is a summary the query builds itself, and
`stored` reads its groups exactly as it reads a table's. A coarser grain is a
function `h : κ → τ` of `g`: the coarse group `t` is the key predicate
`h k = t`, so each `*_exact` theorem above answers it from the finer groups.
The planner's dropped-grain guard is what makes `g` a function of the row: a
partial computed over a join that fans a row into two groups is not `stored`
of the base rows (`Rollup.fanout_partial_double_counts`). -/

section Partials

variable {τ : Type} [DecidableEq τ]

omit [DecidableEq κ] in
/-- The base rows the coarse key predicate keeps are the coarse group. -/
theorem keep_coarser (g : α → κ) (h : κ → τ) (t : τ) (rows : List α) :
    keep g (fun k => decide (h k = t)) rows = slice (fun r => h (g r)) t rows := rfl

theorem Rollup.reaggregate_partial_sum (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (h : κ → τ) (t : τ) :
    sqlSum (stored g ks rows (sumAgg v) (fun k => decide (h k = t))) =
      sumAgg v (slice (fun r => h (g r)) t rows) :=
  Rollup.sum_exact g ks hnd rows hcov v _

/-- A coarse group the rows reach: GROUP BY never emits an empty one. -/
theorem Rollup.reaggregate_partial_count (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (h : κ → τ) (t : τ) (hne : slice (fun r => h (g r)) t rows ≠ []) :
    sqlSum (stored g ks rows (countAgg v) (fun k => decide (h k = t))) =
      countAgg v (slice (fun r => h (g r)) t rows) :=
  Rollup.count_group g ks hnd rows hcov v _ hne

theorem Rollup.reaggregate_partial_min (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (h : κ → τ) (t : τ) :
    sqlMin (stored g ks rows (minAgg v) (fun k => decide (h k = t))) =
      minAgg v (slice (fun r => h (g r)) t rows) :=
  Rollup.min_exact g ks rows hcov v _

theorem Rollup.reaggregate_partial_max (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (h : κ → τ) (t : τ) :
    sqlMax (stored g ks rows (maxAgg v) (fun k => decide (h k = t))) =
      maxAgg v (slice (fun r => h (g r)) t rows) :=
  Rollup.max_exact g ks rows hcov v _

theorem slice_ne_nil_of_mem_groups (g : α → κ) (ks : List κ) (rows : List α) (k : κ)
    (hk : k ∈ groups g ks rows) : slice g k rows ≠ [] := by
  intro he
  simp [groups, he] at hk

/-- **Re-aggregated partials are partials.** Re-aggregating a grain-`g` GROUP
BY to the coarser grain `h ∘ g`, one row per coarse group the rows reach, is
the table a GROUP BY at `h ∘ g` stores. A still coarser grain re-aggregates
it in turn, so a chain of grains reads the rows once. -/
theorem Rollup.reaggregated_sum_is_partial (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (h : κ → τ) (ts : List τ) :
    (groups (fun r => h (g r)) ts rows).map
        (fun t => sqlSum (stored g ks rows (sumAgg v) (fun k => decide (h k = t)))) =
      storedAll (fun r => h (g r)) ts rows (sumAgg v) :=
  List.map_congr_left (fun t _ => Rollup.reaggregate_partial_sum g ks hnd rows hcov v h t)

theorem Rollup.reaggregated_count_is_partial (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (h : κ → τ) (ts : List τ) :
    (groups (fun r => h (g r)) ts rows).map
        (fun t => sqlSum (stored g ks rows (countAgg v) (fun k => decide (h k = t)))) =
      storedAll (fun r => h (g r)) ts rows (countAgg v) :=
  List.map_congr_left (fun t ht => Rollup.reaggregate_partial_count g ks hnd rows hcov v
    h t (slice_ne_nil_of_mem_groups _ ts rows t ht))

theorem Rollup.reaggregated_min_is_partial (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (h : κ → τ) (ts : List τ) :
    (groups (fun r => h (g r)) ts rows).map
        (fun t => sqlMin (stored g ks rows (minAgg v) (fun k => decide (h k = t)))) =
      storedAll (fun r => h (g r)) ts rows (minAgg v) :=
  List.map_congr_left (fun t _ => Rollup.reaggregate_partial_min g ks rows hcov v h t)

theorem Rollup.reaggregated_max_is_partial (g : α → κ) (ks : List κ) (rows : List α)
    (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int) (h : κ → τ) (ts : List τ) :
    (groups (fun r => h (g r)) ts rows).map
        (fun t => sqlMax (stored g ks rows (maxAgg v) (fun k => decide (h k = t)))) =
      storedAll (fun r => h (g r)) ts rows (maxAgg v) :=
  List.map_congr_left (fun t _ => Rollup.reaggregate_partial_max g ks rows hcov v h t)

end Partials

/-- A partial computed over a join that puts one row in two groups (a tree
read once per tag) double counts on a re-sum, while its `MAX` survives. -/
theorem Rollup.fanout_partial_double_counts :
    let fanned : List (Nat × Int) := [(1, 5), (2, 5)]
    sqlSum ((([1, 2] : List Nat).map
        (fun k => sumAgg (fun r : Nat × Int => some r.2) (slice (·.1) k fanned)))) =
        some 10 ∧
      sqlMax ((([1, 2] : List Nat).map
        (fun k => maxAgg (fun r : Nat × Int => some r.2) (slice (·.1) k fanned)))) =
        some 5 := by
  decide

/-- A stored column answers only an aggregate of its own argument: the stored
`sum(x)` re-sums to `sum(x)`, never `sum(x * 2)`. A signature built from the
argument's columns alone conflated them. -/
theorem Rollup.stored_column_answers_its_own_argument :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    sqlSum (stored (·.1) [1, 2] rows (sumAgg v) (fun _ => true)) ≠
      sumAgg (fun r => (v r).map (2 * ·)) (keep (·.1) (fun _ => true) rows) := by
  decide

/-- A partial below the target grain holds one value per finer group. Read into
an expression without its re-sum (`sum(x) + 1` at a grain `case` derives from
`species`), one target group answers once per finer group. -/
theorem Rollup.unsummed_partial_splits_a_group :
    let rows : List (Nat × Int) := [(1, 3), (2, 6)]
    let coarse : Nat → Nat := fun _ => 0
    (stored (·.1) [1, 2] rows (sumAgg (fun r => some r.2))
        (fun k => decide (coarse k = 0))).length = 2 ∧
      sqlSum (stored (·.1) [1, 2] rows (sumAgg (fun r => some r.2))
        (fun k => decide (coarse k = 0))) = some 9 := by
  decide

/-! ## Filters on a stored group value

A WHERE over an aggregate at the summary's own grain (`sum(x) by city,
species > 3` beside a `(city, species)` summary) is a predicate on each
group's stored value, so it is a predicate on the summary key, and
`Rollup.sum_exact` applies: filter the summary rows, then re-sum. -/

/-- **A filter on a stored group value rolls up.** -/
theorem Rollup.group_value_filter_exact (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (agg : List α → Option Int) (p : Option Int → Bool)
    (q : κ → Bool) :
    let gate : κ → Bool := fun k => p (agg (slice g k rows)) && q k
    sqlSum (stored g ks rows (sumAgg v) gate) = sumAgg v (keep g gate rows) :=
  Rollup.sum_exact g ks hnd rows hcov v _

/-- A rolled-up plan that drops the group-value filter re-sums every group:
`sum(x) by k > 3` over groups summing to 3 and 5 answers 8, not 5. -/
theorem Rollup.dropped_group_filter_overcounts :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    let gate : Nat → Bool := fun k =>
      (sumAgg v (slice (·.1) k rows)).any (· > 3)
    sqlSum (stored (·.1) [1, 2] rows (sumAgg v) (fun _ => true)) = some 8 ∧
      sumAgg v (keep (·.1) gate rows) = some 5 := by
  decide

/-- The filter's aggregate is read at its own grain, never re-summed first at
a grain that does not determine it: summed over both groups (one `tree_form`
holding two species), `sum(x) by k > 3` holds for the pair and keeps the
group summing to 3. -/
theorem Rollup.resummed_condition_misfilters :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    let resummed : Bool := (sumAgg v rows).any (· > 3)
    let gate : Nat → Bool := fun k =>
      (sumAgg v (slice (·.1) k rows)).any (· > 3)
    (if resummed then sumAgg v rows else none) = some 8 ∧
      sumAgg v (keep (·.1) gate rows) = some 5 := by
  decide

/-- **Grouped by a dimension's column, a filter on a stored group value still
rolls up.** `d` reads a column of a dimension keyed on the summary's grain
(`tree_form` of `species`): the target group `t` is the key predicate
`d k = t`, so the summary rows the gate keeps, joined to `d` and re-summed per
`t`, are the base rows the gate keeps in that group. -/
theorem Rollup.group_value_filter_joined_exact {τ : Type} [DecidableEq τ]
    (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (agg : List α → Option Int) (p : Option Int → Bool)
    (d : κ → τ) (t : τ) :
    let gate : κ → Bool := fun k => p (agg (slice g k rows))
    sqlSum (stored g ks rows (sumAgg v) (fun k => gate k && decide (d k = t))) =
      sumAgg v (slice (fun r => d (g r)) t (keep g gate rows)) := by
  intro gate
  rw [Rollup.group_value_filter_exact g ks hnd rows hcov v agg p
    (fun k => decide (d k = t))]
  simp only [keep, slice, List.filter_filter, Bool.and_comm, gate]

/-- The joined plan filters before it groups by `d`: filtering after a re-sum
per `t` applies `sum(x) by k > 3` to each form's total, keeping a group whose
own sum is 3 beside one summing to 5 in the same form. -/
theorem Rollup.joined_group_filter_after_resum_misfilters :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    let d : Nat → Nat := fun _ => 0
    let gate : Nat → Bool := fun k =>
      (sumAgg v (slice (·.1) k rows)).any (· > 3)
    (if (sumAgg v (slice (fun r => d r.1) 0 rows)).any (· > 3)
      then sumAgg v rows else none) = some 8 ∧
      sumAgg v (slice (fun r => d r.1) 0 (keep (·.1) gate rows)) = some 5 := by
  decide

/-! ## Filters on a group value at a coarser grain

A WHERE over an aggregate at a grain the summary's grain refines (`sum(x) by
city > 6` beside a `(city, species)` summary) reads one value per coarse key
`c k`. That value is itself a re-sum of the summary rows sharing `c k`
(`Rollup.reaggregate_partial_sum`), so the gate is again a predicate on the
summary key: filter the summary rows by the coarse value joined back on `c`,
then re-sum. -/

/-- **A filter on a coarser group value rolls up.** The coarse value is the
re-sum of the summary's partials over the rows sharing `c k`; gating each
summary row by it and re-summing is the base rows the gate keeps. -/
theorem Rollup.coarse_group_value_filter_exact {σ : Type} [DecidableEq σ]
    (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v w : α → Option Int) (c : κ → σ) (p : Option Int → Bool) (q : κ → Bool) :
    let coarse : κ → Option Int := fun k =>
      sqlSum (stored g ks rows (sumAgg w) (fun k' => decide (c k' = c k)))
    sqlSum (stored g ks rows (sumAgg v) (fun k => p (coarse k) && q k)) =
      sumAgg v (keep g
        (fun k => p (sumAgg w (slice (fun r => c (g r)) (c k) rows)) && q k) rows) := by
  intro coarse
  have hc : coarse = fun k => sumAgg w (slice (fun r => c (g r)) (c k) rows) :=
    funext fun k => Rollup.reaggregate_partial_sum g ks hnd rows hcov w c (c k)
  rw [hc]
  exact Rollup.sum_exact g ks hnd rows hcov v _

/-- The gate reads the coarse value, never the partial a summary row stores
under the same name: two species of one city summing to 3 and 5 pass
`sum(x) by city > 4` together (8), while gating each row by its own partial
keeps only the 5. -/
theorem Rollup.coarse_gate_on_partial_misfilters :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    let c : Nat → Nat := fun _ => 0
    sqlSum (stored (·.1) [1, 2] rows (sumAgg v)
        (fun k => (sumAgg v (slice (·.1) k rows)).any (· > 4))) = some 5 ∧
      sumAgg v (keep (·.1)
        (fun k => (sumAgg v (slice (fun r => c r.1) (c k) rows)).any (· > 4)) rows) =
        some 8 := by
  decide

/-- A coarse gate is re-summed at its own key, never at the target's: summary
rows `((city, species), x)` with species 1 in both cities (3 and 10) and
species 2 in city 0 (5). `select species, sum(x) where sum(x) by city > 9`
keeps city 1 alone, and species 1 sums to 10. Read beside the target off the
same summary scan, the gate was re-summed per species (13 for species 1), so
species 1 passed in both cities and summed to 13. -/
theorem Rollup.gate_resummed_at_target_misfilters :
    let rows : List ((Nat × Nat) × Int) := [((0, 1), 3), ((0, 2), 5), ((1, 1), 10)]
    let v : (Nat × Nat) × Int → Option Int := fun r => some r.2
    let species1 := slice (·.1.2) 1 rows
    sumAgg v (species1.filter fun r =>
        (sumAgg v (slice (·.1.1) r.1.1 rows)).any (· > 9)) = some 10 ∧
      sumAgg v (species1.filter fun _ => (sumAgg v species1).any (· > 9)) = some 13 := by
  decide

/-! ## A re-sum beside the rows holding its partials

A plan that needs one aggregate at two grains (`sum(height)` per `tree_form`
beside `sum(sum(height) by city) by *`) can hold the partials per `(tree_form,
city)` in one node and their re-sum per `tree_form` in another, both under the
aggregate's address. The two are joined on the coarse key `h k` alone: each
partial row then reads its group's re-summed value
(`Rollup.reaggregate_partial_sum`). The partial is no value of any key, so
pairing on it as well keeps only the groups whose partial equals their total
(`Rollup.partial_is_not_a_key`). -/

/-- SQL `=`: UNKNOWN, so no match, when either side is NULL. -/
def sqlEq : Option Int → Option Int → Bool
  | some a, some b => a == b
  | _, _ => false

/-- **A partial joined to its re-sum on the group key reads the group's
value.** -/
theorem Rollup.resum_lookup_exact {τ : Type} [DecidableEq τ]
    (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (h : κ → τ) (k : κ) :
    let resum : τ → Option Int := fun t =>
      sqlSum (stored g ks rows (sumAgg v) (fun k' => decide (h k' = t)))
    resum (h k) = sumAgg v (slice (fun r => h (g r)) (h k) rows) :=
  Rollup.reaggregate_partial_sum g ks hnd rows hcov v h (h k)

/-- Pairing the partial rows with the re-sum on the value as well drops a
group: `broadleaf` holds 3 in one city and 7 in the other, totalling 10, so no
partial row equals the total and the group has no row; a group whose partials
are all NULL is dropped too. -/
theorem Rollup.partial_is_not_a_key :
    let rows : List (Nat × Option Int) := [(1, some 3), (2, some 7)]
    let nulls : List (Nat × Option Int) := [(1, none)]
    let v : Nat × Option Int → Option Int := (·.2)
    let resum : List (Nat × Option Int) → Option Int := fun rs =>
      sqlSum (stored (·.1) [1, 2] rs (sumAgg v) (fun _ => true))
    ((stored (·.1) [1, 2] rows (sumAgg v) (fun _ => true)).filter
        (fun p => sqlEq p (resum rows))).isEmpty ∧
      resum rows = some 10 ∧
      ((stored (·.1) [1, 2] nulls (sumAgg v) (fun _ => true)).filter
        (fun p => sqlEq p (resum nulls))).isEmpty ∧
      (stored (·.1) [1, 2] nulls (sumAgg v) (fun _ => true)).length = 1 := by
  decide

/-- At the summary's own grain a coarse gate keeps whole summary rows: the
identity re-sum of `Rollup.coarse_group_value_filter_exact` with the target
group `k` itself. -/
theorem Rollup.coarse_gate_at_summary_grain {σ : Type} [DecidableEq σ]
    (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v w : α → Option Int) (c : κ → σ) (p : Option Int → Bool) (k : κ) :
    let coarse : κ → Option Int := fun k =>
      sqlSum (stored g ks rows (sumAgg w) (fun k' => decide (c k' = c k)))
    sqlSum (stored g ks rows (sumAgg v) (fun k' => p (coarse k') && decide (k' = k))) =
      sumAgg v (keep g
        (fun k' => p (sumAgg w (slice (fun r => c (g r)) (c k') rows)) && decide (k' = k))
        rows) :=
  Rollup.coarse_group_value_filter_exact g ks hnd rows hcov v w c p _

/-! ## A gate grouped by a dimension's column

`sum(x) by tree_form > 6` beside a `(city, species)` summary reads one value
per `d (s k)`: `s` projects the summary key to the dimension's key (`species`)
and `d` reads the column off it. That is a coarse key like any other, so the
joined plan computes the gate in its own group, joins `d` onto the summary
rows, and joins the gate back on `d`'s value. Grouped by the key `d` hangs off
(`Rollup.dimension_gate_by_its_key_misfilters`), or joined back on part of its
grain (`Rollup.gate_joined_on_part_of_its_grain_misfilters`), it misfilters. -/

/-- **A gate at a dimension's column rolls up.** `coarse_group_value_filter_exact`
with the coarse key `d ∘ s`. -/
theorem Rollup.dimension_gate_exact {β σ : Type} [DecidableEq σ]
    (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v w : α → Option Int) (s : κ → β) (d : β → σ) (p : Option Int → Bool)
    (q : κ → Bool) :
    let gate : κ → Option Int := fun k =>
      sqlSum (stored g ks rows (sumAgg w) (fun k' => decide (d (s k') = d (s k))))
    sqlSum (stored g ks rows (sumAgg v) (fun k => p (gate k) && q k)) =
      sumAgg v (keep g
        (fun k => p (sumAgg w (slice (fun r => d (s (g r))) (d (s k)) rows)) && q k)
        rows) :=
  Rollup.coarse_group_value_filter_exact g ks hnd rows hcov v w (fun k => d (s k)) p q

/-- Two species of one form summing to 3 and 5 pass `sum(x) by form > 6`
together (8); grouped by species, neither passes. -/
theorem Rollup.dimension_gate_by_its_key_misfilters :
    let rows : List (Nat × Int) := [(1, 3), (2, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    let d : Nat → Nat := fun _ => 0
    sumAgg v (keep (·.1)
        (fun k => (sumAgg v (slice (fun r => d r.1) (d k) rows)).any (· > 6)) rows) =
        some 8 ∧
      sumAgg v (keep (·.1)
        (fun k => (sumAgg v (slice (·.1) k rows)).any (· > 6)) rows) = none := by
  decide

/-- Summary rows `((city, species), x)` with species 1 and 2 of different
forms in one city: `sum(x) by city, form > 4` keeps only the 5. Joined back on
`city` alone, a row is kept when any form of its city passes, and the 2 is
kept too. -/
theorem Rollup.gate_joined_on_part_of_its_grain_misfilters :
    let rows : List ((Nat × Nat) × Int) := [((0, 1), 5), ((0, 2), 2)]
    let v : (Nat × Nat) × Int → Option Int := fun r => some r.2
    let form : Nat × Nat → Nat × Nat := fun k => (k.1, k.2 % 2)
    let gate : Nat × Nat → Bool := fun k =>
      (sumAgg v (slice (fun r => form r.1) (form k) rows)).any (· > 4)
    sumAgg v (keep (·.1) gate rows) = some 5 ∧
      sumAgg v (keep (·.1)
        (fun k => rows.any (fun r => r.1.1 == k.1 && gate r.1)) rows) = some 7 := by
  decide

/-! ## COUNT DISTINCT of a grain column

`count_distinct` does not re-aggregate (`Rollup.count_distinct_not_additive`),
but a column of the summary's grain needs no re-aggregation. Each summary row
is a group the base rows hold, so the values the kept summary rows list are
the values the kept base rows list, and so is their distinct count. -/

/-- **The distinct values of a grain column are the summary's.** -/
theorem Rollup.count_distinct_grain_column_exact {β : Type} (g : α → κ)
    (ks : List κ) (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (h : κ → β) (q : κ → Bool) (x : β) :
    x ∈ (keep g q rows).map (fun r => h (g r)) ↔
      x ∈ ((groups g ks rows).filter q).map h := by
  simp only [List.mem_map, keep, List.mem_filter]
  constructor
  · rintro ⟨r, ⟨hr, hq⟩, rfl⟩
    exact ⟨g r, ⟨mem_groups g ks rows hcov r hr, hq⟩, rfl⟩
  · rintro ⟨k, ⟨hk, hq⟩, rfl⟩
    obtain ⟨_, hne⟩ := List.mem_filter.mp hk
    cases hs : slice g k rows with
    | nil => rw [hs] at hne; cases hne
    | cons r _ =>
      have hr : r ∈ slice g k rows := by rw [hs]; exact List.mem_cons_self ..
      have hgr : g r = k := by simpa using (List.mem_filter.mp hr).2
      exact ⟨r, ⟨slice_sub g k rows hr, hgr ▸ hq⟩, by rw [hgr]⟩

/-! ## AVG from a stored SUM and COUNT

`avg` does not re-aggregate itself (`Rollup.avg_not_rollable`), but it is the
quotient of two aggregates that do. Since `/` is true division
(`Functions.div_mul_cancel`), a summary storing `sum(x)` and `count(x)`
answers `avg(x)` at any grain and under any filter its grain determines, as
`case when count = 0 then null else sum / count end` over the re-summed
parts. -/

open Functions in
/-- SQL `AVG`: the true quotient of the non-NULL inputs' sum by their count,
NULL over no non-NULL input. -/
def sqlAvg (xs : List (Option Int)) : Option Frac :=
  if h : 0 < sqlCount xs then some ⟨(xs.map (·.getD 0)).sum, sqlCount xs, h⟩ else none

open Functions in
/-- `case when n = 0 then null else s / n end`, NULL-strict in both parts. A
count is never negative, so `0 < n` is `n != 0`. -/
def avgOfParts : Option Int → Option Int → Option Frac
  | some s, some n => if h : 0 < n then some ⟨s, n, h⟩ else none
  | _, _ => none

theorem sqlCount_pos_some (xs : List (Option Int)) (h : 0 < sqlCount xs) :
    sqlSum xs = some (xs.map (·.getD 0)).sum := by
  have hs : xs.all (·.isNone) = false := by
    apply Bool.eq_false_iff.mpr
    intro ha
    have hz : sqlCount xs = 0 := by
      simp only [sqlCount, Int.natCast_eq_zero, List.countP_eq_zero]
      intro x hx
      simp [(all_none_iff xs).mp ha x hx]
    omega
  simp [sqlSum, hs]

/-- **AVG rolls up from its parts.** The guarded quotient of a summary's
re-summed `sum(x)` and `count(x)` under any predicate on its grain is the
filtered `AVG` over the base rows, the all-NULL group and the empty answer
included. -/
theorem Rollup.avg_of_parts_exact (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks)
    (v : α → Option Int) (q : κ → Bool) :
    avgOfParts (sqlSum (stored g ks rows (sumAgg v) q))
        (sqlSum (stored g ks rows (countAgg v) q)) =
      sqlAvg ((keep g q rows).map v) := by
  rw [Rollup.sum_exact g ks hnd rows hcov v q]
  by_cases hk : keep g q rows = []
  · have hcov' : ∀ r ∈ keep g q rows, g r ∈ ks :=
      fun r hr => hcov r (List.mem_filter.mp hr).1
    have hs : stored g ks rows (countAgg v) q = [] := by
      rw [stored_keep]; exact (storedAll_nil_iff g ks _ hcov' _).mpr hk
    simp [hs, hk, sqlSum, avgOfParts, sqlAvg, sqlCount]
  · rw [Rollup.count_group g ks hnd rows hcov v q hk, sumAgg]
    by_cases hc : 0 < sqlCount ((keep g q rows).map v)
    · simp [sqlCount_pos_some _ hc, avgOfParts, sqlAvg, hc]
    · cases hsum : sqlSum ((keep g q rows).map v) <;> simp [avgOfParts, sqlAvg, hc]

/-- The guard is needed: BigQuery rendered `/` as `coalesce(safe_divide(s, n), 0)`
and Snowflake as `div0(s, n)`, which read a group of only NULL inputs as 0,
where `AVG` is NULL. Both now divide to NULL (`NullReject.zero_fill_not_strict`). -/
theorem Rollup.unguarded_quotient_zero_fills :
    let zeroDivide : Option Int → Option Int → Option Int
      | some s, some n => if n = 0 then some 0 else some (s / n)
      | _, _ => some 0
    zeroDivide (sqlSum [none]) (some (sqlCount [none])) = some 0 ∧
      (sqlAvg [none]).isNone = true := by
  decide

/-! ## The WHERE filters every scan of the select's rows

A summary serving one aggregate and the base rows another are two scans of
the select's rows. A WHERE row atom filters both: a total read off the base
rows beside a summary-served aggregate is the total of the kept rows. Placed
only on the scan carrying its column, it left the other scan whole
(`Rollup.where_filters_every_scan`). -/

/-- Rows `(species, x)` and `select species, sum(x) by * as t, max(min(x) by
species) where species != 2`: `t` is 15 on every row. Read off a base-row scan
the WHERE never reached, it was the total of every row, 17. -/
theorem Rollup.where_filters_every_scan :
    let rows : List (Nat × Int) := [(1, 3), (1, 7), (2, 2), (3, 5)]
    let v : Nat × Int → Option Int := fun r => some r.2
    sumAgg v (rows.filter fun r => r.1 != 2) = some 15 ∧ sumAgg v rows = some 17 := by
  decide

/-- Rows `(species, x)` with `form = species % 2` and `select species, max(x)
by * where form = 0`: a dimension's column filters the base-row scan of the
total through its key, so the total is 2. Joined only onto the summary's
species, it left the total's scan whole: 7
(`Rollup.dimension_column_filters_every_scan`). -/
theorem Rollup.dimension_column_filters_every_scan :
    let rows : List (Nat × Int) := [(1, 3), (1, 7), (2, 2), (3, 5)]
    let v : Nat × Int → Int := fun r => r.2
    ((rows.filter fun r => r.1 % 2 == 0).map v).foldl max 0 = 2 ∧
      (rows.map v).foldl max 0 = 7 := by
  decide

/-! ## A gate's partial is re-summed at the gate's grain

`select species where sum(x) by city <= 2` beside a `(city, species)` summary:
the gate is a re-sum of the summary rows sharing a city. Filtered on the
summary scan grouped by `species`, the partials were re-summed by species. -/

/-- Summary rows `(city, species, h)`: city 1 totals 9 and passes no `<= 2`
gate. Re-summed by species, Tilia (species 3) reads its own 2 and passed
(`Rollup.gate_partial_resummed_off_its_grain`). -/
theorem Rollup.gate_partial_resummed_off_its_grain :
    let rows : List (Nat × Nat × Int) := [(0, 1, 3), (0, 2, 5), (1, 1, 7), (1, 3, 2)]
    let byCity : Nat → Int := fun c => ((rows.filter (·.1 == c)).map (·.2.2)).sum
    let bySpecies : Nat → Int := fun s => ((rows.filter (·.2.1 == s)).map (·.2.2)).sum
    ((rows.filter fun r => byCity r.1 <= 2).map (·.2.1)).length = 0 ∧
      bySpecies 3 = 2 := by
  decide

/-! ## A re-sum is not joined onto rows finer than its partials

`select city, form, max(sum(x) by city, species), count(id), count(id) by form`
beside a summary storing `count(id)` by `(city, species)`: the re-sum of the
stored counts by `form` read the summary rows joined to the trees on `(city,
species)`, though the summary supplied every column it read. Each partial was
counted once per tree. -/

/-- Summary rows `(city, species, n)` and the trees under them: re-summed
alone, 4; joined to the trees first, each partial repeats per tree, 6
(`Rollup.resum_beside_finer_rows_multiplies`). -/
theorem Rollup.resum_beside_finer_rows_multiplies :
    let summary : List (Nat × Nat × Nat) := [(0, 0, 2), (0, 1, 1), (1, 0, 1)]
    let trees : List (Nat × Nat) := [(0, 0), (0, 0), (0, 1), (1, 0)]
    (summary.map (·.2.2)).sum = 4 ∧
      ((summary.flatMap fun s => (trees.filter (· == (s.1, s.2.1))).map
        fun _ => s.2.2)).sum = 6 := by
  decide

/-! ## A WHERE's total reads every row

`select city, species where height > 2 and min(height) by * <= 1` beside a
`(city, species)` summary: the total is computed before the WHERE, over every
row, so the row atom beside it never reaches its input. Its value is the
summary's partials rolled up unfiltered, and the WHERE keeps the same rows
either way. The planner computed it from the trees in a second scan. -/

omit [DecidableEq κ] in
theorem keep_true (g : α → κ) (rows : List α) : keep g (fun _ => true) rows = rows := by
  simp [keep]

/-- **A total gate reads the summary** (`SUM`): any row predicate `p` beside a
test `t` of the guarded total keeps the same rows whether the total is the
re-sum of the stored partials or the sum over the rows. -/
theorem Rollup.total_gate_from_summary (g : α → κ) (ks : List κ) (hnd : ks.Nodup)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (p : α → Bool) (t : Option (Option Int) → Bool) :
    let s := stored g ks rows (sumAgg v) (fun _ => true)
    rows.filter (fun r => p r && t (total s (sqlSum s))) =
      rows.filter (fun r => p r && t (total rows (sumAgg v rows))) := by
  intro s
  have h := Rollup.grand_total_sum g ks hnd rows hcov v (fun _ => true)
  rw [keep_true] at h
  simp only [s, h]

/-- The same for `MIN`, the total the sweep's seeds gate on. -/
theorem Rollup.total_gate_from_summary_min (g : α → κ) (ks : List κ)
    (rows : List α) (hcov : ∀ r ∈ rows, g r ∈ ks) (v : α → Option Int)
    (p : α → Bool) (t : Option (Option Int) → Bool) :
    let s := stored g ks rows (minAgg v) (fun _ => true)
    rows.filter (fun r => p r && t (total s (sqlMin s))) =
      rows.filter (fun r => p r && t (total rows (minAgg v rows))) := by
  intro s
  have h := Rollup.grand_total_min g ks rows hcov v (fun _ => true)
  rw [keep_true] at h
  simp only [s, h]

/-! ## A renamed grain is the same grain

`select id, city as v0, max(x ? max(x) by city, species >= 10) having max(x) by
city, species < 5`: the HAVING's aggregate reads `by species, v0` once the
select renames `city`, and the partial election took the filter's `max(x) by
city, species` for a strictly finer partial of it. A rename is a bijection on
the grain's values: the groups are the same, so neither is a partial of the
other, and re-aggregating one into the other is the identity
(`renamed_grain_same_groups`). -/

/-- Grouped by `(city, species)` or by `(species, v0)` with `v0 = city`, the
three trees fall in the same two groups (`renamed_grain_same_groups`). -/
theorem Rollup.renamed_grain_same_groups :
    let rows : List (Int × Int × Int) := [(1, 1, 3), (1, 1, 5), (2, 1, 7)]
    let byCity := (rows.map fun (c, s, _) => (c, s)).eraseDups
    let byRename := (rows.map fun (c, s, _) => (s, c)).eraseDups
    byCity.length = 2 ∧ byRename.map (fun (s, c) => (c, s)) = byCity := by
  decide

/-! ## A filtered scan carries its filter columns

`select max(min(x) by city), min(min(x) by form) where city = 'A'`: both
nested aggregates roll up from the `(city, species)` summary, and the roots
were split into one scan per aggregate. `city` went with the per-city scan,
and the per-form scan, which the WHERE filters below its own grain, read
every city. A scan-filtered root is sourced with the WHERE's row columns
(`split_scan_reads_every_row`). -/

/-- Summary rows `(city, form, lo)`: under `city = 1` the least per-form
minimum is 3; read off every city it is 2 (`split_scan_reads_every_row`). -/
theorem Rollup.split_scan_reads_every_row :
    let rows : List (Int × Int × Int) := [(1, 1, 3), (1, 1, 5), (2, 1, 7), (2, 2, 2)]
    let least := fun (xs : List (Int × Int × Int)) => (xs.map (·.2.2)).min?
    least (rows.filter (·.1 == 1)) = some 3 ∧ least rows = some 2 := by
  decide

end Rollup
end Trilogy

namespace Trilogy.Rollup

/-! ## Groups merged across a re-aggregation must not read each other

A group computes its members in one pass, so it reads every input of each.
`min(x) by form`, re-aggregated from `min(x) by species`, shares a group with
`sum(x) by form`; `max(x ? sum(x) by form = 3)` by species shares one with
`min(x) by species`. Each member's lineage is acyclic, but the two groups read
each other (`merged_groups_read_each_other`). Split by depth, the groups are
acyclic again (`split_groups_acyclic`). -/

/-- Members: 0 `min by species`, 1 the filtered `max`, 2 `min by form`,
3 `sum by form`, 4 the filter. Each pair is (input, reader). -/
def memberEdges : List (Nat × Nat) := [(0, 2), (3, 4), (4, 1)]

/-- The group edges a partition of the members induces. -/
def groupEdges (group : Nat → Nat) : List (Nat × Nat) :=
  (memberEdges.map fun (a, b) => (group a, group b)).filter fun (a, b) => a ≠ b

/-- `g` reads `h` within two steps of `groupEdges`. -/
def reads (edges : List (Nat × Nat)) (g h : Nat) : Bool :=
  edges.contains (h, g) || edges.any fun (a, b) => b == g && edges.contains (h, a)

/-- Members 0 and 1 in group 0, 2 and 3 in group 1, the filter in group 2. -/
def merged : Nat → Nat
  | 0 | 1 => 0
  | 2 | 3 => 1
  | _ => 2

/-- Group 0 split by depth: member 1 reads the filter, member 0 reads rows. -/
def split : Nat → Nat
  | 0 => 0
  | 1 => 3
  | 2 | 3 => 1
  | _ => 2

theorem merged_groups_read_each_other :
    reads (groupEdges merged) 0 1 ∧ reads (groupEdges merged) 1 0 := by
  decide

theorem split_groups_acyclic :
    (List.range 4).all fun g => (List.range 4).all fun h =>
      !(reads (groupEdges split) g h && reads (groupEdges split) h g) := by
  decide

end Trilogy.Rollup

namespace Trilogy.Rollup

/-! ## A coarser aggregate beside the summary's rows

`select city, species, sum(x) by city` reads the summary's `(city, species)`
rows and `sum(x) by city` re-summed from them, joined on `city`
(`coarse_resum_joined_on_its_grain`). Read off the same row stream as the
`(city, species)` keys, the stored partial is the per-species sum
(`coarse_read_at_row_grain_misreads`). -/

/-- Summary rows `(city, species, h)`. -/
def coarseRows : List (Int × Int × Int) := [(1, 1, 3), (1, 2, 5), (2, 1, 7), (2, 3, 2)]

def resumBy (city : Int) : Int :=
  ((coarseRows.filter (·.1 == city)).map (·.2.2)).sum

theorem coarse_resum_joined_on_its_grain :
    coarseRows.map (fun (c, s, _) => (c, s, resumBy c)) =
      [(1, 1, 8), (1, 2, 8), (2, 1, 9), (2, 3, 9)] := by
  decide

theorem coarse_read_at_row_grain_misreads :
    coarseRows.map (fun (c, s, h) => (c, s, h)) ≠
      coarseRows.map (fun (c, s, _) => (c, s, resumBy c)) := by
  decide

/-! ## A filtered scan beside a filtered summary adds only multiplicity

`select city, tree_form, count(tree_id) as v0, count(tree_id) by city as v1
where tree_form = 'broadleaf'`: `v1` re-sums the summary's `(city, species)`
counts, which the WHERE filters through `species` (`tree_form` is a function
of it). The trees the WHERE kept were joined in beside them, supplying
nothing: each partial repeated once per kept tree, city A counted 5 for 3
(`filtered_passenger_multiplies`). A key predicate applied to the summary
already keeps exactly the keys a kept tree has (`key_filter_is_semijoin`),
so the scan is a passenger and is dropped. -/

/-- A predicate of the key keeps the summary rows a kept row's key names,
whenever every summary key has a row. -/
theorem key_filter_is_semijoin {κ : Type} [DecidableEq κ] (summary : List (κ × Int)) (rows : List κ)
    (p : κ → Bool) (hcov : ∀ s ∈ summary, s.1 ∈ rows) :
    summary.filter (fun s => (rows.filter p).contains s.1) =
      summary.filter (fun s => p s.1) := by
  apply List.filter_congr
  intro s hs
  have h := hcov s hs
  cases hp : p s.1 <;> simp [h, hp]

/-- Summary rows `(city, species, n)`, species 1 rejected; the kept trees.
Re-summed alone city 0 holds 2, joined to its trees 4. -/
theorem filtered_passenger_multiplies :
    let summary : List (Nat × Nat × Nat) := [(0, 0, 2), (0, 1, 1), (1, 0, 1)]
    let kept := summary.filter (·.2.1 == 0)
    let trees : List (Nat × Nat) := [(0, 0), (0, 0), (1, 0)]
    ((kept.filter (·.1 == 0)).map (·.2.2)).sum = 2 ∧
      (((kept.filter (·.1 == 0)).flatMap fun s =>
        (trees.filter (· == (s.1, s.2.1))).map fun _ => s.2.2)).sum = 4 := by
  decide

/-! ## A filter of the aggregate's own keys commutes with its re-sum

`select city, species, sum(x) by city where city = 'A'`: the WHERE keeps or
drops whole cities, so `sum(x) by city` over the kept rows is the unfiltered
re-sum of the summary at every kept city (`group_filter_commutes_with_resum`),
and the coarse rollup reads the summary under it. A WHERE finer than the
aggregate's keys (`species = 'Acer'` beside `by city`) changes the sum and
keeps the trees. -/

theorem group_filter_commutes_with_resum {α κ : Type} [DecidableEq κ] (g : α → κ)
    (p : κ → Bool) (v : α → Int) (rows : List α) (k : κ) (hk : p k = true) :
    (((rows.filter fun r => p (g r)).filter fun r => g r == k).map v).sum =
      ((rows.filter fun r => g r == k).map v).sum := by
  rw [List.filter_filter]
  congr 2
  apply List.filter_congr
  intro r _
  by_cases h : g r = k <;> simp [h, hk]

end Trilogy.Rollup

namespace Trilogy.Rollup

/-! ## An aggregate by a property of the row key re-sums the summary

`select species, sum(x) by form`: `form` is a property of `species`, so every
summary row `(city, species, h)` falls in one form group, and re-summing the
partials by `form` is the sum over the trees (`property_resum_exact`); joined
back to each species on its form, it reads no tree. A grain mixing a row key
in (`by city, form` beside `city, species`) is no such lookup: with no other
side holding the `(city, species)` pairs, the rows are the `(city, form)`
groups paired with each species of the form, and `(B, Quercus)` comes back
though no tree has it (`mixed_grain_pairs_on_property`). -/

/-- Trees `(city, species, h)` and the species' form. -/
def propTrees : List (Int × Int × Int) := [(0, 0, 3), (0, 0, 4), (0, 1, 5), (1, 0, 7), (1, 2, 2)]
def propForm : Int → Int
  | 2 => 1
  | _ => 0

/-- The summary: one partial sum per `(city, species)`. -/
def propSummary : List (Int × Int × Int) := [(0, 0, 7), (0, 1, 5), (1, 0, 7), (1, 2, 2)]

def sumByForm (rows : List (Int × Int × Int)) (f : Int) : Int :=
  ((rows.filter fun r => propForm r.2.1 == f).map (·.2.2)).sum

theorem property_resum_exact :
    [0, 1].all fun f => sumByForm propSummary f == sumByForm propTrees f := by
  decide

/-- `(city, form)` groups paired with the species of each form: `(1, 1)`, a
pair no tree has, is among them. -/
theorem mixed_grain_pairs_on_property :
    let groups : List (Int × Int) := [(0, 0), (1, 0), (1, 1)]
    let species : List Int := [0, 1, 2]
    let paired := groups.flatMap fun g =>
      (species.filter fun s => propForm s == g.2).map fun s => (g.1, s)
    (1, 1) ∈ paired ∧ ¬ propTrees.any fun t => t.1 == 1 && t.2.1 == 1 := by
  decide

end Trilogy.Rollup

namespace Trilogy.Rollup

/-! ## A value over a partial reads it finished

`select form, max(h) by * - max(h)` off the summary: the per-species maxima
are partials of the form's. `total - partial` computed on the summary's rows is
one value per species, and a dedup keeps both
(`value_off_a_partial_is_per_summary_row`); the partial is re-aggregated to
its own grain before anything reads it. -/

/-- Per-species maxima `(species, form, max)`; the total is 7. -/
def partialMax : List (Int × Int × Int) := [(0, 0, 7), (1, 0, 5), (2, 1, 2)]

theorem value_off_a_partial_is_per_summary_row :
    ((partialMax.filter fun r => r.2.1 == 0).map fun r => 7 - r.2.2) = [0, 2] ∧
      7 - ((partialMax.filter fun r => r.2.1 == 0).map (·.2.2)).foldl max 0 = 0 := by
  decide

/-! ## A filter finer than a re-sum is applied below it

`select min(count(id) by form) where city = 1 and species = 0` off the
summary: the stored counts were summed by species, then joined back to the
summary's `(city, species)` rows to apply `city = 1`. Each kept group still
counts the trees of the rejected city (`filter_above_resum_keeps_rejected`). -/

/-- The summary `(city, species, n)`. -/
def storedCounts : List (Int × Int × Int) := [(0, 0, 2), (1, 0, 1), (1, 2, 1)]

def countOf (rows : List (Int × Int × Int)) (s : Int) : Int :=
  ((rows.filter fun r => r.2.1 == s).map (·.2.2)).sum

theorem filter_above_resum_keeps_rejected :
    let kept := storedCounts.filter fun r => r.1 == 1
    countOf kept 0 = 1 ∧
      (if kept.any fun r => r.2.1 == 0 then countOf storedCounts 0 else 0) = 3 := by
  decide

/-- **Filtering before the re-sum is the answer over the kept rows**, for any
filter on the summary's own keys. -/
theorem filter_below_resum_exact (rows : List (Int × Int × Int))
    (p : Int × Int × Int → Bool) (s : Int) :
    countOf (rows.filter p) s =
      ((rows.filter fun r => p r && r.2.1 == s).map (·.2.2)).sum := by
  simp [countOf, List.filter_filter, Bool.and_comm]

/-! ## A rename is the grain it names

`select city as k, species ? min(height) by tree_form != 2 as v0, sum(height)
by k as v1` off the summary: the stored sums were re-summed by `city`, and the
result was read as still partial, because its grain is written `k` and its
rows' is `city`. FINAL summed it again over the tree rows it was joined to: A's
Acer, two trees, showed 16 for 8 (on main too). -/

/-- The summary `(city, species, h)`: A's sum is 8, final at `city` whatever
the grain is called; summed again over A's two Acer trees it is 16
(`renamed_grain_is_final`). -/
theorem renamed_grain_is_final :
    let summary : List (Nat × Nat × Nat) :=
      [(0, 0, 3), (0, 1, 5), (0, 2, 0), (1, 0, 7), (1, 3, 2)]
    let byCity (c : Nat) := ((summary.filter (·.1 == c)).map (·.2.2)).sum
    let acerTreesOfA : List Nat := [0, 1]
    byCity 0 = 8 ∧ (acerTreesOfA.map fun _ => byCity 0).sum = 16 := by
  decide

end Trilogy.Rollup
