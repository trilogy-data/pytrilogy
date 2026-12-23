"""Every expression the grammar takes formats to text that reads back as the
same query. A new function belongs in `EXPRESSIONS`."""

import re

import pytest

from trilogy import Dialects
from trilogy.parsing.render import Renderer

MODEL = """
const mp <- {'a': 1};
const numbered <- {1: 'x'};
const neg <- {-1: 'x'};
const st <- struct(1 -> a);
const sp <- struct(1 -> a);
const mp2 <- {"a": struct(2 -> b)};
const stt <- struct(struct(1 -> a) -> q);
def same(x) -> x;
const nested <- {'a': struct(2 -> b)};
const ms <- struct({'k': 3} -> m);
const arr <- [1,2,3];
const sa <- [struct(1 -> a)];
const am <- {'a': [1,2]};
const s <- 'abc';
const f <- 1.5;
const i <- 4;
const j <- 2;
const b <- true;
const d <- '2024-01-02'::date;
const ts <- '2024-01-02 03:04:05'::timestamp;
key id int;
property id.v float;
property id.g string;
def dbl(x) -> x*2;
def pos(x) -> x>1;
def addup(x,y) -> x+y;
datasource t (id, v, g) grain (id) query '''select 1 id, 2.0 v, 'x' g union all select 2, 3.0, 'y' ''';
"""

EXPRESSIONS = r"""
st ."a"
cast(sum(v) by g as string)
(sum(v) by g)::string
cast(cast(i as string) as int)
cast(-1 as string)
cast(v ? v>2 as string)
cast(rank(id) over (order by v desc) as string)
cast(group(v) by g as string)
cast(not b as string)
st."a"::string
st."a" + 1
getattr(coalesce(st,st),"a")
getattr(mp2["a"],"b")
getattr(st ? i=4,"a")
getattr(case when b then st else st end,"a")
getattr(getattr(stt,"q"),"a")
getattr(@same(st),"a")
getattr((st),"a")
getattr(unnest(sa),"a")
getattr(struct(1 -> a),"a")
mp['a']
mp["a"]
{'a': 1}['a']
{'a': 1, 'b': 2}['b']
numbered[1]
neg[-1]
getattr(st,'a')
st['a']
st['a'] + 1
st['a']::string
(st)['a']
stt['q']['a']
st.a
st."a"
nested['a'].b
nested['a'].b::string
nested['a'].b + 1
-mp['a']
(-mp['a']) ** 2
mp['a'] ** 2
mp['a']::string
(mp['a']::string)::int
(i+1)::string
(-i)::string
arr[1]
arr[-1]
am['a'][1]
am['a']
sa[1].a
getattr(sa[1],'a')
getattr(st,'a')::string
getattr(ms,'m')['k']
split(s,'b')[1]
[1,2,3][1]
(case when b then arr else arr end)[1]
(case when b then mp else mp end)['a']
case when mp['a']=1 then 2 else 3 end
case i when 4 then 1 else 0 end
case i when 4 then mp['a'] else 0 end
struct(mp['a'] -> q)
struct(i+1 -> q, s -> r)
struct('x' -> q)
struct(struct(1 -> a) -> q)
{'a':1}
{-1:'x'}
struct(1 -> a).a
coalesce(mp['a'],0)
mp['a'] in (1,2)
mp['a'] = 1
mp['a'] is null
not b
bool(i)
nullif(i,4)
len(s)
greatest(i,j)
least(i,j)
concat(s,'x')
concat_ws('-',s,'x')
s || 'x'
s like 'a%'
s ilike 'A%'
s not like 'a%'
s not ilike 'a%'
like(s,'a%')
ilike(s,'a%')
upper(s)
lower(s)
split(s,'b')
strpos(s,'b')
contains(s,'b')
trim(s)
ltrim(s)
rtrim(s)
replace(s,'a','b')
substring(s,1,2)
regexp_extract(s,'a')
regexp_extract(s,'(a)',1)
regexp_extract(s,'(a)',0)
regexp_contains(s,'a')
regexp_replace(s,'a','b')
hash(s,md5)
hash(s,sha256)
hex(s)
grain(s,i)
grain(s)
add(i,j)
subtract(i,j)
multiply(i,j)
divide(i,j)
mod(i,2)
mod(i,j)
i % j
i % (j+1)
i % 2
mod(i,2) + 1
log(f)
log(f,2)
round(f)
round(f,1)
floor(f)
ceil(f)
abs(f)
sqrt(f)
random(1)
bit_and(i,j)
bit_or(i,j)
bit_xor(i,j)
bit_shift_left(i,j)
bit_shift_right(i,j)
array_sum(arr)
array_distinct(arr)
array_sort(arr)
array_sort(arr,desc)
array_sort(arr,asc)
array_to_string(arr,',')
array_transform(arr,@dbl)
array_filter(arr,@pos)
array_reduce(arr,@addup,0)
generate_array(1,5,1)
map_keys(mp)
map_values(mp)
map_keys(mp)[1]
geo_from_text('POINT(1 1)')
geo_point(1.0,2.0)
geo_x(geo_point(1.0,2.0))
geo_y(geo_point(1.0,2.0))
geo_distance(geo_point(1.0,2.0),geo_point(1.0,2.0))
geo_contains(geo_point(1.0,2.0),geo_point(1.0,2.0))
geo_centroid(geo_point(1.0,2.0))
geo_transform(geo_point(1.0,2.0),4326,3857)
date(ts)
datetime(ts)
timestamp(ts)
second(ts)
minute(ts)
hour(ts)
day(d)
day_name(d)
day_of_week(d)
week(d)
month(d)
month_name(d)
quarter(d)
year(d)
format_time(ts,'%Y')
parse_time('2024','%Y')
date_trunc(d,month)
date_part(d,month)
date_part(d,day_of_week)
date_add(d,day,1)
date_sub(d,day,1)
date_diff(d,d,day)
current_date()
current_datetime()
current_timestamp()
cast(i as string)
cast(i as numeric(10,2))
cast(i+1 as string)
unnest(arr)
unnest([1,2])
unnest(am['a'])
@dbl(i)
@dbl(mp['a'])
'it\'s'
"it's"
'''it's q'''
''
(1,2)
[1,mp['a']]
sum(v)
sum(v) by g
sum(v) by *
avg(v)
count(id)
count(distinct(id))
count_distinct(id)
max(v)
min(v)
array_agg(v)
stddev(v)
variance(v)
any(v)
bool_or(v>1)
bool_and(v>1)
sum(id ? v>2)
v ? v>2
filter v where v>2
filter v where mp['a']=1
(v+1) ? v>2
rank(id) over (order by v desc)
rank id by v desc
row_number id over g by v desc
lag(v,2) over (order by id asc)
lag(v,-1) over (order by id asc)
lead(v) over (partition by g order by id asc)
lag 2 v by id asc
sum(v) over (partition by g order by id asc)
sum(v) over ()
dense_rank(id) over (order by v desc)
rank(id) over (order by v desc)+1
group(v) by g
group(v)
distinct(g)
(select max(v)->mm)
(select max(v) as mm)
v between 1 and 2
v not in (1,2)
v > 1 and v < 3
i - (j - 1)
i / (j * 2)
""".strip().splitlines()


def format_and_plan(text: str) -> tuple[str, str]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.environment.parse(MODEL)
    _, statements = executor.environment.parse(text)
    rendered = Renderer(environment=executor.environment).render_statement_string(
        statements
    )
    sql = executor.generate_sql("select x;")[-1]
    # a formatted operand may gain redundant parentheses
    return rendered, re.sub(r"[()\s]", "", sql)


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_expression_round_trip(expression: str):
    rendered, sql = format_and_plan(f"auto x <- {expression};")
    assert format_and_plan(rendered) == (rendered, sql)
