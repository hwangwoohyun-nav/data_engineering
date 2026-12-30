-- 학습용 stream UDF (07장): 집계
local function one(rec) return 1 end
local function add(a, b) return a + b end

function count(stream)
  return stream : map(one) : reduce(add)
end

local function age_of(rec) return rec["age"] or 0 end
function sum_age(stream)
  return stream : map(age_of) : reduce(add)
end

local function adult(rec) return (rec["age"] or 0) >= 30 end
function count_adults(stream)
  return stream : filter(adult) : map(one) : reduce(add)
end

local function city_map(rec)
  local m = map()
  m[rec["city"]] = 1
  return m
end
local function merge_maps(a, b)
  return map.merge(a, b, add)
end
function count_by_city(stream)
  return stream : map(city_map) : reduce(merge_maps)
end
