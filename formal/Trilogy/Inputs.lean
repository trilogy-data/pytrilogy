/-!
# Input providers: which values a per-value source is called for

A source with column inputs (`address fn(latitude, longitude)`, a program) is
called once per distinct input value a joined source, its provider, holds.
The query keeps a called row only beside a provider row that has a partner in
every source inner-joined beyond it and passes the WHERE, so a value no such
provider row carries needs no call (`trilogy/core/address_inputs.py`).

`keep p` is every test of a provider row that does not read what the function
returns: its partners and the conjuncts over them. `q p o` is the rest of the
condition, which does.

- `narrowed_same_rows`: calling only for the inputs of kept provider rows
  returns the rows that calling for every input does.
- `narrowed_sub`: those calls are among the calls for every input.
- `needed_call`: a kept provider row whose call returns a row the rest of the
  condition passes cannot lose its call, so no correct call set is smaller
  except by a call that returns nothing kept.
- `semi_iff_join`, `chain_iff_join`: `key in (select key from S where c)`,
  nested once per join, is exactly having an inner-join partner chain.
- `output_conjunct_narrows_nothing`, `or_branch_narrows_nothing`,
  `left_join_narrows_nothing`: what may not narrow, each by a query that
  loses a row when it does.

Checked by `tests/test_input_narrowing.py`, which counts the function's calls.
-/

namespace Trilogy
namespace Inputs

variable {P V O : Type} [DecidableEq V]

/-- The query's rows when the function is called only for `calls`: a provider
row pairs with each row its input's call returns, where both tests pass. -/
def rows (input : P → V) (f : V → List O) (keep : P → Bool) (q : P → O → Bool)
    (calls : List V) (ps : List P) : List (P × O) :=
  ps.flatMap fun p =>
    if input p ∈ calls then
      ((f (input p)).filter fun o => keep p && q p o).map fun o => (p, o)
    else []

/-- One call per input value the provider holds. -/
def every (input : P → V) (ps : List P) : List V := ps.map input

/-- One call per input value of a provider row the query can keep. -/
def narrowed (input : P → V) (keep : P → Bool) (ps : List P) : List V :=
  (ps.filter keep).map input

theorem mem_rows (input : P → V) (f : V → List O) (keep : P → Bool)
    (q : P → O → Bool) (calls : List V) (ps : List P) (p : P) (o : O) :
    (p, o) ∈ rows input f keep q calls ps ↔
      p ∈ ps ∧ input p ∈ calls ∧ o ∈ f (input p) ∧ keep p = true ∧ q p o = true := by
  unfold rows
  simp only [List.mem_flatMap]
  constructor
  · rintro ⟨p', hp', h⟩
    by_cases hc : input p' ∈ calls
    · simp only [hc, ite_true, List.mem_map, List.mem_filter, Bool.and_eq_true] at h
      obtain ⟨o', ⟨ho', hk, hq⟩, heq⟩ := h
      cases heq
      exact ⟨hp', hc, ho', hk, hq⟩
    · simp [hc] at h
  · rintro ⟨hp, hc, ho, hk, hq⟩
    refine ⟨p, hp, ?_⟩
    simp only [hc, ite_true, List.mem_map, List.mem_filter, Bool.and_eq_true]
    exact ⟨o, ⟨ho, hk, hq⟩, rfl⟩

omit [DecidableEq V] in
theorem narrowed_sub (input : P → V) (keep : P → Bool) (ps : List P) (v : V) :
    v ∈ narrowed input keep ps → v ∈ every input ps := by
  simp only [narrowed, every, List.mem_map, List.mem_filter]
  rintro ⟨p, ⟨hp, _⟩, rfl⟩
  exact ⟨p, hp, rfl⟩

/-- The narrowed calls return every row: the same list, in the same order. -/
theorem narrowed_same_rows (input : P → V) (f : V → List O) (keep : P → Bool)
    (q : P → O → Bool) (ps : List P) :
    rows input f keep q (narrowed input keep ps) ps =
      rows input f keep q (every input ps) ps := by
  unfold rows
  rw [List.flatMap_def, List.flatMap_def]
  congr 1
  apply List.map_congr_left
  intro p hp
  have hall : input p ∈ every input ps := List.mem_map.mpr ⟨p, hp, rfl⟩
  by_cases hk : keep p = true
  · have hin : input p ∈ narrowed input keep ps :=
      List.mem_map.mpr ⟨p, List.mem_filter.mpr ⟨hp, hk⟩, rfl⟩
    simp [hin, hall]
  · have hf : keep p = false := by simpa using hk
    have hnil : (f (input p)).filter (fun o => keep p && q p o) = [] := by
      simp [hf]
    simp [hnil]

/-- A call set missing a kept row's input loses that row. -/
theorem needed_call (input : P → V) (f : V → List O) (keep : P → Bool)
    (q : P → O → Bool) (calls : List V) (ps : List P) (p : P) (o : O)
    (hp : p ∈ ps) (hk : keep p = true) (ho : o ∈ f (input p)) (hq : q p o = true)
    (hmiss : input p ∉ calls) :
    (p, o) ∈ rows input f keep q (every input ps) ps ∧
      (p, o) ∉ rows input f keep q calls ps := by
  constructor
  · exact (mem_rows ..).mpr ⟨hp, List.mem_map.mpr ⟨p, hp, rfl⟩, ho, hk, hq⟩
  · intro h
    exact hmiss ((mem_rows ..).mp h).2.1

/-! ## A partner in an inner-joined source is `key in (select ...)` -/

variable {S T K K' : Type} [DecidableEq K] [DecidableEq K']

/-- `key in (select key from S where c)`. -/
def semi (key : S → K) (c : S → Bool) (ss : List S) (k : K) : Bool :=
  decide (k ∈ (ss.filter c).map key)

theorem semi_iff_join (key : S → K) (c : S → Bool) (ss : List S) (k : K) :
    semi key c ss k = true ↔ ∃ s ∈ ss, key s = k ∧ c s = true := by
  simp only [semi, decide_eq_true_eq, List.mem_map, List.mem_filter]
  constructor
  · rintro ⟨s, ⟨hs, hc⟩, rfl⟩
    exact ⟨s, hs, rfl, hc⟩
  · rintro ⟨s, hs, rfl, hc⟩
    exact ⟨s, ⟨hs, hc⟩, rfl⟩

/-- A second source joined beyond the first nests inside its subquery: the
provider row is kept iff a pair of joined rows passes both filters. -/
theorem chain_iff_join (key : S → K) (c : S → Bool) (out : S → K')
    (key' : T → K') (c' : T → Bool) (ss : List S) (ts : List T) (k : K) :
    semi key (fun s => c s && semi key' c' ts (out s)) ss k = true ↔
      ∃ s ∈ ss, ∃ t ∈ ts,
        key s = k ∧ key' t = out s ∧ c s = true ∧ c' t = true := by
  rw [semi_iff_join]
  constructor
  · rintro ⟨s, hs, hk, h⟩
    rw [Bool.and_eq_true, semi_iff_join] at h
    obtain ⟨hc, t, ht, hkt, hct⟩ := h
    exact ⟨s, hs, t, ht, hk, hkt, hc, hct⟩
  · rintro ⟨s, hs, t, ht, hk, hkt, hc, hct⟩
    refine ⟨s, hs, hk, ?_⟩
    rw [Bool.and_eq_true, semi_iff_join]
    exact ⟨hc, t, ht, hkt, hct⟩

/-! ## What may not narrow

Cities `1` and `2` are the provider rows and their own inputs; the function
returns one reading, ten times its input. -/

def reading (v : Int) : List Int := [v * 10]

def cities : List Int := [1, 2]

/-- `where temp > 15`: only the call tells which city passes, so narrowing by
it would need the calls it is meant to save. Every city is still called. -/
theorem output_conjunct_narrows_nothing :
    narrowed id (fun _ => true) cities = every id cities ∧
      rows id reading (fun _ => true) (fun _ o => decide (o > 15)) [2] cities =
        [(2, 20)] := by decide

/-- `where city = 1 or temp > 15`: `city = 1` rejects city `2`, whose row the
other branch keeps. Narrowing by one branch of an OR loses it. -/
theorem or_branch_narrows_nothing :
    let q := fun (p o : Int) => decide (p = 1) || decide (o > 15)
    rows id reading (fun _ => true) q (every id cities) cities = [(1, 10), (2, 20)] ∧
      rows id reading (fun _ => true) q
        (narrowed id (fun p => decide (p = 1)) cities) cities = [(1, 10)] := by
  decide

/-- A LEFT join keeps a provider row with no partner, so `keep` is true of
every row and the partner test of the INNER join would lose city `2`. -/
theorem left_join_narrows_nothing :
    let partner := semi (id : Int → Int) (fun _ => true) [1]
    rows id reading (fun _ => true) (fun _ _ => true) (every id cities) cities =
        [(1, 10), (2, 20)] ∧
      rows id reading (fun _ => true) (fun _ _ => true)
        (narrowed id partner cities) cities = [(1, 10)] := by
  decide

end Inputs
end Trilogy
