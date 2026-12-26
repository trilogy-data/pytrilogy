"""`formal/Trilogy/Filters.lean` (`filtered_value_on_its_keys`,
`filtered_key_groups_rows`, `alone_keeps_passing_rows`): a sixth family of
random selects against the raw-row oracle of `test_oracle_sweep_laws.py`, in
what the fifth names as left: a `?` as a select target outside an aggregate.
A filtered column (`species ? tree_form = 'broadleaf' as f`) is written alone,
beside the select's keys, as a group key of aggregates and windows, in a
HAVING and in an `order by`; a filtered aggregate (`sum(height) ? c`) beside
the keys that decide its condition.

Semantics as in the fifth family, plus: `x ? c` is `x` on the rows `c` holds
on and NULL on the others, a value of each row, so it groups the rows as any
key does and a rejected row is a NULL group; its condition's aggregates and
sets read the rows the WHERE kept; a select of filtered values alone returns
the rows the condition keeps.

Every condition here is a function of the keys of the value it filters
(`species ? tag = 'x'` is not written): where it is not, what one species
shows for trees that disagree is undecided
(docs/handoff_formalization_next.md, area 4)."""

import random
from collections import defaultdict
from copy import deepcopy
from functools import cache

import pytest

from tests.discovery.test_oracle_compositions_laws import (
    by_text,
    cond_text,
    condition,
    membership,
)
from tests.discovery.test_oracle_expressions_laws import (
    EXACT,
    KEYSETS3,
    ROWS3,
    grains,
    key_text,
    ordered,
)
from tests.discovery.test_oracle_spellings_laws import OPS, closure2, compare
from tests.discovery.test_oracle_sweep_laws import (
    ARG,
    REJECTED,
    THRESHOLDS,
    lit,
    padded,
    same_rows,
)
from tests.discovery.test_oracle_windows_laws import (
    _window_of_none,
    scoped_eval,
    target_eval,
    target_text,
    window,
    window_values,
)
from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY
from trilogy import Dialects, Environment
from trilogy.executor import Executor

ROW_COLUMNS = {"tree_id", "city", "species", "tree_form", "height", "tag", "tall"}
# what the keys of a filtered column determine: the columns its condition reads
DETERMINED = {
    "tree_id": ROW_COLUMNS,
    "height": ROW_COLUMNS,
    "tag": ROW_COLUMNS,
    "tall": ROW_COLUMNS,
    "species": {"species", "tree_form"},
    "tree_form": {"species", "tree_form"},
    "city": {"city"},
}
FILTERED = ["tree_id", "species", "species", "city", "tree_form", "height", "tag"]
FILTERED_AGGS = ["count", "sum", "max", "min"]
FILTERS = ("fcol", "fagg")


def reads(c) -> set[str]:
    """The columns a condition's value depends on, per row."""
    k = c[0]
    if k in ("row", "null", "in", "mem"):
        return {c[1]}
    if k == "between":
        return {"height"}
    if k == "coalesce":
        return {"tree_form"}
    if k in ("gate", "gate_null", "gate_in"):
        return set(c[2])
    if k in ("gate2", "gate_diff"):
        return set(c[2]) | set(c[4])
    if k == "not":
        return reads(c[1])
    return reads(c[1]) | reads(c[2])


def decided_by(rng: random.Random, allowed: set[str]):
    """A condition reading only `allowed`: constant where those are."""
    for _ in range(200):
        c = condition(rng, rng.choice([0, 0, 1]))
        if reads(c) <= allowed:
            return c
    return ("gate", "count", [], ">", rng.choice(THRESHOLDS))


def keyed_grains(keys: list[str]) -> list[list[str]]:
    """A filtered total beside rows is open: `(min(height) by *) ? tag = 'x'`
    is read as one value for the statement."""
    return [g for g in grains(keys) if g] or [keys]


def filtered(rng: random.Random, keys: list[str]):
    roll = rng.random()
    if roll < 0.75 or not keys:
        col = rng.choice(FILTERED)
        return ("fcol", col, decided_by(rng, DETERMINED[col]))
    inner = (
        ("agg", rng.choice(FILTERED_AGGS))
        if roll < 0.9
        else ("by", rng.choice(FILTERED_AGGS), rng.choice(keyed_grains(keys)))
    )
    return ("fagg", inner, decided_by(rng, closure2(keys) & ROW_COLUMNS))


def other(rng: random.Random, keys: list[str], names: list[str]):
    """A value beside the filtered ones; `names` are the select's group keys,
    the filtered columns among them."""
    roll = rng.random()
    if roll < 0.3 and names:
        return window(rng, names)
    if roll < 0.5:
        inner = membership(rng) if rng.random() < 0.6 else condition(rng, 1)
        return ("fmem", rng.choice(FILTERED_AGGS), inner)
    if roll < 0.75:
        return ("agg", rng.choice(EXACT))
    return ("by", rng.choice(EXACT), rng.choice(grains(keys)))


def filter_text(t, parens: bool) -> str:
    cond = cond_text(t[2], top=not parens)
    if t[0] == "fcol":
        return f"{t[1]} ? {cond}"
    inner = t[1]
    if inner[0] == "agg":
        return f"{inner[1]}({ARG[inner[1]]}) ? {cond}"
    return f"({by_text(inner[1], inner[2])}) ? {cond}"


def having(rng: random.Random, targets: list):
    numeric = [
        i
        for i, t in enumerate(targets)
        if t[0] not in FILTERS or t[0] == "fagg" or t[1] == "height"
    ]
    nullable = [i for i, t in enumerate(targets) if t[0] in FILTERS]
    if numeric and rng.random() < 0.5:
        return ("out", rng.choice(numeric), rng.choice(OPS), rng.choice(THRESHOLDS))
    return ("isnull", rng.choice(nullable), rng.random() < 0.5)


def having_text(h) -> str:
    if h[0] == "out":
        return f"v{h[1]} {h[2]} {lit(h[3])}"
    return f"v{h[1]} is {'' if h[2] else 'not '}null"


def having_holds(h, values: list) -> bool:
    if h[0] == "out":
        return compare(h[2], values[h[1]], h[3]) is True
    return (values[h[1]] is None) == h[2]


def _padded_value(t, kept: list[dict]):
    """A target on the row padded beside a total: an aggregate over nothing,
    NULL where it reads the row."""
    if t[0] == "win":
        return _window_of_none(t)
    if t[0] in ("fcol", "fagg"):
        return None
    return target_eval(t, [], kept, {})


def oracle(keys, targets, where, hv, order, limit, alone: bool, texts: list[str]):
    kept = [r for r in ROWS3 if where is None or scoped_eval(where, r, ROWS3) is True]
    columns = [i for i, t in enumerate(targets) if t[0] == "fcol"]
    passes = {
        i: [scoped_eval(targets[i][2], r, kept) is True for r in kept] for i in columns
    }
    if alone and columns:
        # a select of a filtered column alone is the rows its condition keeps
        held = [r for r, ok in zip(kept, passes[0]) if ok]
        out = list(dict.fromkeys((r[targets[0][1]],) for r in held))
        return ordered(out, order, limit) if order else out
    rows = [
        {**r, **{f"v{i}": r[targets[i][1]] if passes[i][n] else None for i in columns}}
        for n, r in enumerate(kept)
    ]
    names = keys + [f"v{i}" for i in columns]
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in names)].append(r)
    wins = {
        i: window_values(t, names, groups)
        for i, t in enumerate(targets)
        if t[0] == "win"
    }
    if not groups and padded(keys, texts):
        values = [_padded_value(t, kept) for t in targets]
        if hv is not None and not having_holds(hv, values):
            return []
        return [(None,) * len(keys) + tuple(values)]
    out = []
    for key, group in groups.items():
        values = []
        for i, t in enumerate(targets):
            if t[0] == "fcol":
                values.append(group[0][f"v{i}"])
            elif t[0] == "fagg":
                held = scoped_eval(t[2], group[0], kept) is True
                values.append(
                    target_eval(t[1], group, kept, group[0]) if held else None
                )
                if alone and not held:
                    break
            elif i in wins:
                values.append(wins[i][key])
            else:
                values.append(target_eval(t, group, kept, group[0]))
        else:
            if hv is None or having_holds(hv, values):
                out.append(key[: len(keys)] + tuple(values))
    return ordered(out, order, limit) if order else out


def shape6(seed: int) -> tuple[str, list[tuple]]:
    rng = random.Random(seed)
    keys = rng.choice(KEYSETS3)
    filters = [filtered(rng, keys) for _ in range(rng.choice([1, 1, 1, 2]))]
    columns = [f"v{i}" for i, t in enumerate(filters) if t[0] == "fcol"]
    rest = [other(rng, keys, keys + columns) for _ in range(rng.choice([0, 0, 1, 2]))]
    alone = not keys and not rest
    targets = (filters[:1] if alone else filters) + rest
    where = condition(rng, rng.choice([0, 1, 2])) if rng.random() < 0.6 else None
    hv = having(rng, targets) if not alone and rng.random() < 0.25 else None
    names = list(keys) + [f"v{i}" for i in range(len(targets))]
    order = limit = None
    # every output is ordered on, so the rows a limit keeps are decided
    if rng.random() < 0.3:
        cols = list(range(len(names)))
        rng.shuffle(cols)
        order = [(i, rng.random() < 0.5, rng.random() < 0.5) for i in cols]
        limit = rng.choice([1, 2, 3])
    group_keys = keys + columns
    texts = [key_text(k) for k in keys] + [
        (
            filter_text(t, seed % 3 == 0)
            if t[0] in FILTERS
            else target_text(t, group_keys if t[0] == "win" else keys)
        )
        + f" as v{i}"
        for i, t in enumerate(targets)
    ]
    q = "select " + ", ".join(texts)
    if where:
        q += " where " + cond_text(where, top=seed % 2 == 1)
    if hv:
        q += " having " + having_text(hv)
    if order:
        q += " order by " + ", ".join(
            f"{names[i]} {'desc' if d else 'asc'} nulls {'first' if nf else 'last'}"
            for i, d, nf in order
        )
        q += f" limit {limit}"
    return q + ";", oracle(keys, targets, where, hv, order, limit, alone, texts)


SEEDS = 400
# a sample of the 1,810 seeds in 0-20,000 that 0.3.531 fixed (each failed on
# main), the ones a first version of the round broke (5741, 7585, 11897,
# 12260, 17195, 19498), and 14276, which planned right or wrong by hash seed
FOUND_SEEDS = [
    460, 543, 651, 763, 1074, 1088, 1216, 1230, 1604, 1725, 1733, 1734, 1882,
    1939, 2071, 2093, 2219, 2256, 2267, 2285, 2339, 2424, 2463, 2470, 2669,
    2671, 2680, 2802, 2991, 3099, 3270, 3272, 3297, 3332, 3417, 3489, 4224,
    4402, 4491, 4560, 4598, 4910, 4924, 5168, 5221, 5331, 5736, 5741, 5801,
    5867, 5918, 6021, 6065, 6153, 6192, 6246, 6663, 6672, 6771, 6923, 6974,
    6984, 7207, 7277, 7478, 7585, 7636, 7680, 7742, 7846, 7849, 7970, 7991,
    7995, 8377, 8457, 8471, 9101, 9235, 9363, 9500, 9760, 9780, 10099, 10292,
    10366, 10426, 10457, 10913, 11020, 11036, 11172, 11174, 11255, 11319,
    11326, 11684, 11800, 11897, 11916, 12202, 12212, 12260, 12272, 12402,
    12535, 12551, 12588, 12673, 12675, 12686, 12753, 12769, 13083, 13273,
    13548, 13680, 13765, 13815, 13819, 13849, 13989, 14140, 14174, 14276,
    14300, 14306, 14323, 14475, 14587, 14951, 14968, 15277, 15367, 15521,
    15735, 15736, 15833, 15836, 16088, 16097, 16163, 16168, 16243, 16317,
    16519, 16735, 16767, 17195, 17283, 17313, 17324, 17910, 17918, 18157,
    18271, 18303, 18386, 18389, 18422, 18526, 18543, 18623, 18788, 18876,
    18880, 18986, 19039, 19042, 19229, 19291, 19331, 19374, 19498, 19500,
    19552, 19841, 19868, 19935,
    # 0.3.532: a filter stream paired below its grain, a collapse past the
    # select's other key, a property grouped past by its hidden key
    6561, 8237, 8819, 8983, 12692, 14687, 16397, 22124, 23264, 25756, 26633,
    28080, 29139, 30277, 30681, 32425, 33862, 35245, 37814, 38603,
    # 0.3.534: a filter's keys and condition columns kept on its rows, a gate
    # under its condition re-applied on them, a decided filter deduplicated
    # past its hidden key
    12986, 13488, 20181, 23888, 30937, 41909, 42287, 43265, 44631, 45444,
    46449, 48542, 48567, 49997, 52847, 54424, 55172, 57937, 59782,
    # 0.3.535: a shown filter an aggregate answers read with the select's
    # keys beside it
    20025, 20955, 24114, 25247, 27088, 30256, 30456, 31900, 36448, 36977,
    39296, 40546, 41916, 47769, 50507, 57793, 59771, 62466, 69047, 70342,
    71319, 73639, 76828, 79687,
    # 0.3.536: a set holds no select keys, a set's input parents no derived
    # key, a shown filter meets the gate on its grain, and a gate beside a
    # WHERE membership is backfilled onto the outputs
    854, 930, 1306, 1820, 2356, 3456, 3594, 3634, 3777, 3884, 3915, 4122,
    4425, 4586, 4639, 5085, 5213, 5690, 5706, 5953, 6484, 6854, 7404, 8126,
    8768, 9068, 9582, 9743, 10503, 11518, 11600, 11741, 12337, 12460, 12508,
    12927, 12928, 13179, 13920, 14317, 15308, 15706, 16447, 16504, 16930,
    17435, 17591, 17759, 17815, 18285, 18628, 18809, 18864, 19226,
    19292, 19423, 80568, 82423, 82889, 83127, 84440, 85135, 85660, 85675,
    85723, 90166, 91873, 92007, 93028, 93577, 93700, 93784, 95193, 95283,
    96257, 96425, 96630, 97546, 98204, 99771,
    # 0.3.537: a WHERE reaches a filter through its row parents, not a set's
    # input or its condition's value; a total splits no key; a condition's
    # aggregates meet it on their grain; a partial chain reads not its head
    855, 2922, 4180, 5105, 8962, 10213, 12386, 14626, 17186, 17748, 18255,
    18960, 20590, 20712, 20822, 22570, 22720, 26037, 26048, 26530, 27487,
    28092, 28247, 28656, 31938, 32150, 32456, 34318, 35857, 39736, 41480,
    41946, 42954, 43446, 46121, 46222, 46467, 46633, 46975, 47183, 47972,
    48170, 49074, 49171, 49321, 51728, 56265, 56917, 58095, 60338, 61434,
    63839, 65598, 66376, 67071, 67844, 68201, 68457, 68885, 69251, 69300,
    70315, 70484, 71788, 71909, 73954, 79516, 83007, 84861, 85694, 86405,
    87935, 88362, 90797, 91229, 92525, 92801, 93401, 93956, 95099, 95264,
    95295, 96559, 96587, 99252, 101162, 102209, 102614, 104327, 105498, 106327,
    108370, 108466, 108499, 109332, 109876, 111272, 113128, 114764,
    115007, 115712, 117080, 118822, 119219, 119222, 119366,
    # 0.3.538: a set beside a stream supplies no column, no key and no gate
    # it did not apply; the select reads the set its WHERE kept
    7424, 9683, 9904, 9919, 10902, 12841, 16538, 17067, 17300, 17550, 18372,
    18617, 20619, 23659, 24401, 24727, 25203, 26891, 28562, 32992, 34094,
    35437, 35812, 39374, 39983, 42512, 44577, 45454, 46798, 49355, 50368,
    50539, 52621, 54364, 58207, 60068, 60364, 61606, 61657, 61947, 62960,
    63381, 63406, 64001, 66701, 67954, 69742, 74237, 76515, 81599, 82117,
    82898, 87323, 87620, 91307, 92202, 93985, 96931, 108294, 109496, 110932,
    111303, 115173, 117965, 120789, 121072, 123427, 124330, 125180, 125328,
    126657, 127819, 128462, 130249, 130782, 133525, 136239, 137582,
    # 0.3.539: the summary set gates, a coarse side's gate, a set's stored
    # column (and 43195, which its first version broke)
    43195, 47078, 62004, 77287, 107276, 138477, 138625, 139232, 144447,
    145165, 146440, 151597, 152317,
    # 0.3.540: a gate reaches a filter through its set, a lookup side counts
    # once, a row value keeps the key its WHERE read
    963, 2486, 5962, 9759, 12138, 25880, 28569, 45005, 48195, 61425, 72863,
    73814, 79112, 84913, 90443, 105862, 109445, 111069, 113302, 115212,
    160158, 160721, 163965, 165922, 167663, 175136, 177677, 178393, 179615,
    # 0.3.541: a window reads the gated rows, a filtered aggregate reads its
    # rows, a predicate's aggregate keys no group, a total gates the rows
    841, 1097, 8474, 8880, 9884, 12376, 14427, 17527, 19214, 59678, 72714,
    180857, 182211, 182890, 183022, 183175, 183197, 186629, 190095, 191380,
    191590, 194381, 196634, 196668, 198475, 198644, 198735,
    # 0.3.542: a gate's grain is its atom's, a peel skips a set, a filter's
    # rows are keyed by its outputs
    190661, 201221, 201879,
    # 0.3.543: an all-rows marker is no key, a padded side that applied a
    # NULL-holding gate is the population, a hosted key passed the gate, a
    # derived key off a peel pairs on its inputs (8532 and 39289 were right
    # on main and raised since 0.3.537)
    7232, 7739, 8532, 13411, 17742, 39289, 220239, 220357, 222515, 223645,
    225376, 225484, 226656, 227645, 228850, 230300, 231659, 234391, 236083,
    239495, 239635, 239791,
    # 0.3.543: a dedup shows the all-rows marker a parent hid (130215 broke
    # under the first all-rows fix)
    130215,
    # 0.3.543: fixed across the full 0-240,000 A/B
    20565, 23823, 26782, 29086, 32790, 34232, 35268, 40097, 42572, 43037,
    43717, 51480, 56835, 61448, 61517, 62525, 71941, 78712, 80641, 80898,
    83655, 86581, 89903, 92203, 95382, 96077, 97637, 98076, 99563, 113137,
    117074, 119620, 123660, 123864, 124365, 125149, 126596, 127322, 132824,
    133959, 135320, 135831, 136586, 140634, 144444, 149440, 149466, 152307,
    152743, 156992, 163611, 165374, 172055, 173363, 173737, 184974, 185997,
    187204, 190792, 195260, 198604, 204919, 208889, 211780, 213174, 213328,
    213931, 216560, 217166,
    # 0.3.544: a total goes with its gate, a window numbering rows is gated,
    # FINAL pairs on the select's grain, sets beside their readers key none
    # of them (the recursions)
    349, 667, 3730, 10955, 12294, 12695, 20699, 25000, 25190, 25230, 27091,
    34189, 34462, 35456, 39589, 41462, 45523, 47820, 54656, 66863, 70671,
    78425, 80303, 91727, 91969, 94099, 94534, 111857, 117002, 119253, 126566,
    126590, 127669, 129194, 135676, 137711, 142008, 147418, 151681, 159640,
    161496, 171031, 177584, 191855, 197547, 199349, 207061, 225740, 230844,
    235307, 240133, 240474, 241822, 254088, 256563, 257753,
    # 0.3.545: a filter keeps the keys it derives and what its node
    # determines, a roll-up stays out of a filter's grouping, a grouped side
    # pairs on its siblings' keys, no lookup reads a filter's rows
    3796, 5172, 6905, 8790, 14670, 23582, 25096, 34376, 39268, 44755, 53496,
    69873, 71474, 73798, 76737, 77948, 80327, 85677, 92585, 92891, 94727,
    100817, 102885, 109919, 110028, 116138, 117982, 121478, 123992, 126693,
    128085, 129123, 135134, 137247, 139195, 139739, 139976, 141896, 143051,
    148120, 150281, 150799, 153350, 153497, 156683, 156836, 159632, 162190,
    170854, 225806, 255107, 260615, 261790, 269661, 270862, 275599, 279431,
    279838, 282615, 283865, 285119, 294582, 299138, 300059, 302185, 310916,
    311144, 311912, 319097,
    # 0.3.545: right on main, broken by this round's first versions
    110957, 177741, 178520, 219659, 244567,
    # 0.3.546: shown properties without their key are keys of one tuple
    287310,
    # 0.3.547
    18629, 275116, 305799, 309283, 313914, 326039, 333300, 339324, 360768,
    366506, 367871, 367969, 371180,
    # 0.3.547: right on main, broken by this round's first versions
    320174, 337508, 360794, 363929, 366732,
    # 0.3.547: fixed (25496), and broken by this round's first versions
    25496, 202700,
    # 0.3.547: wrong or raising on main, right since
    24710, 61769, 71700, 79635, 145514, 155908, 183765, 198442,
    # 0.3.548: raising on main since 0dc73d5 (a resolution's shared lists)
    56748, 109993, 133070, 148003, 179018, 209818, 214459, 241222, 271064,
    282954, 293096, 337693, 352942, 370184,
    # 0.3.548: wrong or raising on main, right since
    5381, 91381, 261807, 296704, 357526,
    # 0.3.549: wrong on main, right since
    51436, 216029, 324222, 365745, 399347, 415104,
    # 0.3.549: right on main, broken by this round's first versions
    382064, 385880, 386754, 389664, 398665, 412117, 418930, 419148,
    # 0.3.550: wrong or raising on main, right since
    380776, 399191, 427448, 438085, 438261, 447252, 447377,
    # 0.3.550: right on main, broken by this round's first versions
    424050, 428019, 440994, 452092, 452443, 456994,
    # 0.3.550: right on main to 380,000, broken by this round's first versions
    218754, 351815,
    # 0.3.550: wrong or raising on main to 380,000, right since
    30677, 41530, 48949, 68765, 71241, 83978, 114821, 141502, 146267, 169058,
    199620, 204389, 207567, 245208, 374328,
    # 0.3.551: wrong on main, right since
    452943, 474429, 488901, 495470, 498843, 214459,
    # 0.3.551: right on main, broken by this round's first versions
    32380, 302185,
    # 0.3.552: wrong on main, right since
    323880, 327544, 329184, 527117, 528309, 529221, 531905, 532925, 539591,
    # 0.3.553: wrong on main, right since
    382884, 547660, 554244, 570362,
    # 0.3.553: right on main, extra joins under this round's first versions
    541084, 541506, 548077, 576414,
    # 0.3.554: wrong on main, right since
    112517, 141488, 175744, 354330, 436742, 520804, 576179, 618120,
    # 0.3.554: right on main, broken by this round's first versions
    599983,
    # 0.3.555: wrong on main, right since
    281660, 402349, 538864, 652125,
    # 0.3.556: wrong on main, right since; 691038 broke on the first fix
    660213, 660832, 691038,
    # open until 0.3.585: two parents covering each other were both dropped
    12425,
    # open until 0.3.589: a FINAL gate beside a stored aggregate, a window
    # numbering rows a set gate rejects, keys split over two filters
    96629, 513155, 683500, 689177,
    # open until 0.3.591: an elected column a sibling claimed, a total beside
    # a set
    409042, 534766,
    # open until 0.3.592: a filter read past its host through a set, a
    # condition-phase twin; 240133 broke on the first fix
    472860, 508385, 240133,
]  # fmt: skip
# leads, failing on main too (docs/handoff_formalization_next.md, area 4b):
# what the planner raises or DuckDB rejects, or None for wrong rows. The last
# ones were right on main.
OPEN: dict[tuple[int, str], str | None] = {}


def cases():
    for seed in dict.fromkeys((*range(SEEDS), *FOUND_SEEDS, *(s for s, _ in OPEN))):
        for model in ("base", "summary"):
            marks = [pytest.mark.xfail(strict=True)] if (seed, model) in OPEN else []
            yield pytest.param(seed, model, marks=marks)


@cache
def fresh(model: str) -> tuple[Executor, Environment]:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    return exec, deepcopy(exec.environment)


@pytest.mark.parametrize("seed, model", list(cases()))
def test_filtered_select_matches_raw_row_oracle(seed: int, model: str):
    """Each case plans on a copy of the parsed model, as the sweep does."""
    query, expected = shape6(seed)
    exec, pristine = fresh(model)
    exec.environment = deepcopy(pristine)
    try:
        sql = exec.generate_sql(query)[-1]
        rows = exec.execute_raw_sql(sql).fetchall()
    except Exception as e:
        if REJECTED in str(e):
            return
        if (reason := OPEN.get((seed, model))) is not None and reason not in str(e):
            pytest.fail(f"{query}\n{e}", pytrace=False)
        raise
    assert same_rows(rows, expected), f"{query}\n{sql}"
