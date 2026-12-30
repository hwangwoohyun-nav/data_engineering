-- 학습용 record UDF 모음 (07장)
local function split(s, sep)
  local out = {}
  for piece in string.gmatch(s, "([^" .. sep .. "]+)") do out[#out + 1] = piece end
  return out
end

-- 레코드가 없으면 만들고, 있으면 counter 를 더한다. 새 값을 돌려준다.
function add(rec, bin, delta)
  if not aerospike:exists(rec) then
    rec[bin] = delta
    aerospike:create(rec)
  else
    rec[bin] = (rec[bin] or 0) + delta
    aerospike:update(rec)
  end
  return rec[bin]
end

-- 메타데이터 읽기
function meta(rec)
  return map { gen = record.gen(rec), ttl = record.ttl(rec), set = record.setname(rec), digest_type = type(record.digest(rec)), digest_len = bytes.size(record.digest(rec)), key = record.key(rec), bins = record.numbins(rec) }
end

-- 조건부 삭제: bin 값이 v 와 같으면 삭제하고 true
function delete_if(rec, bin, v)
  if rec[bin] == v then
    aerospike:remove(rec)
    return true
  end
  return false
end

-- 오류 던지기
function fail(rec)
  error("boom from lua")
end

-- 리스트/맵 반환, 인자 타입 확인
function types(rec, a, b, c)
  return list { type(a), type(b), type(c), tostring(a), tostring(b) }
end

-- TTL 바꾸기
function set_ttl(rec, ttl)
  record.set_ttl(rec, ttl)
  aerospike:update(rec)
  return record.ttl(rec)
end

-- 샌드박스 확인
function sandbox(rec)
  return map { os = tostring(os), io = tostring(io), loadstring = tostring(loadstring), debug = tostring(debug) }
end

-- 다른 레코드 읽기 시도
function read_other(rec)
  return tostring(aerospike.get)
end
