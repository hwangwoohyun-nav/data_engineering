# 09. 영속성: RDB 와 AOF

**한 줄 요약**: RDB 는 fork 한 자식이 쓰는 **시점 스냅샷**(압축된 한 파일, 백업·재시작 빠름, 마지막 저장 이후는 잃음), AOF 는 **쓰기 명령 로그**(7.0 multi-part: base + incr + manifest, `appendfsync` 로 유실 창 조절, rewrite 로 압축). 둘 다 켜면 재시작 때 **AOF 를 읽는다**. `CONFIG SET appendonly yes` 는 설정 파일에 반영하지 않으면 재시작 뒤 무시되어 RDB 만 읽는다 — 실험으로 확인한 가장 흔한 사고. 8.10 `BACKUP` 은 AOF 가 꺼져 있어도 base+incr+manifest 한 벌을 만들어 `preload-file` 로 복원한다.

## 핵심 개념

### RDB (스냅샷)
- `save <초> <변경수>`(기본 `3600 1 300 100 60 10000`), `SAVE`(동기, 서버 멈춤), `BGSAVE`(fork). 자식이 임시 파일에 쓰고 완성되면 rename → **파일은 언제나 완전한 상태**라 실행 중 복사해도 안전하다(백업은 cron 으로 복사). 부모는 copy-on-write 덕에 계속 서비스 (`rdb_last_cow_size`).
- fork 시점 이후의 쓰기는 스냅샷에 없다(`rdb_changes_since_last_save` 가 fork 뒤부터 다시 센다). `BGSAVE` 중 또 `BGSAVE` → `Background save already in progress`; `BGSAVE SCHEDULE` 은 **AOF rewrite 중일 때** 예약하는 옵션이지 BGSAVE 중에는 같은 에러.
- `dump.rdb` 는 `REDIS0017`(매직 5 + RDB 버전 4자리, 8.12 는 17) 로 시작, `rdbcompression`/`rdbchecksum`(CRC64) 기본 on. `redis-check-rdb` 로 검증. `LASTSAVE` = `rdb_last_save_time`. `DEBUG RELOAD` 는 저장 후 다시 읽어 `rdb_last_load_keys_loaded` 를 채운다.
- 실험용 `rdb-key-save-delay <µs>`(키당 지연) 로 BGSAVE 를 느리게 만들어 진행 중 상태를 관찰했다.
- **`stop-writes-on-bgsave-error yes`**(기본): BGSAVE 가 실패하면(`rdb_last_bgsave_status err`, 디스크 권한/용량) 다음 성공 때까지 쓰기 명령이 `MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk…` 로 거부된다. 읽기는 된다. 운영에서 "갑자기 쓰기만 안 된다" 의 단골 원인.
- 종료: `SHUTDOWN`/SIGTERM 은 save 포인트가 있으면 동기 SAVE 후 종료(`shutdown-on-sigterm`), `SHUTDOWN NOSAVE|SAVE|NOW|FORCE|ABORT`. SIGKILL 은 저장 없음.

### AOF (append only file)
- `appendonly yes` 를 **켜는 순간** 첫 rewrite 로 base 를 만든다(`aof_rewrite_in_progress`/`aof_rewrite_scheduled`, 끝나면 `aof_enabled 1`). 그 사이 SHUTDOWN 은 거부될 수 있다.
- 7.0 multi-part: `appenddirname`(기본 `appendonlydir/`) 안에 `appendonly.aof.N.base.rdb`(`aof-use-rdb-preamble yes`, 끄면 `.base.aof` 명령 로그), `appendonly.aof.N.incr.aof`(RESP 그대로: `*2 $6 SELECT $1 0`, `*3 $3 SET …`), `appendonly.aof.manifest`(`file … seq N type b|i`). rewrite 는 자식이 새 base 를 쓰는 동안 부모가 **새 incr 파일**을 열어 계속 쓰고, 끝나면 manifest 를 원자적으로 교체(7.0 이전의 메모리 버퍼·이중 쓰기가 없어졌다).
- `BGREWRITEAOF` 는 `BGSAVE` 중이면 `scheduled` 로 예약되고(자식 둘이 동시에 디스크 I/O 를 하지 않도록), `appendonly no` 여도 base 파일을 만든다. 자동 rewrite: `auto-aof-rewrite-percentage 100`(마지막 rewrite 뒤 100% 커지면) + `auto-aof-rewrite-min-size 64mb`. 같은 키를 3000 번 덮어쓰자 rewrite 뒤 1 개로 접혔다.
- `appendfsync always`(명령마다 fsync, 파이프라인은 묶어서 group commit) / `everysec`(기본, 백그라운드 스레드가 1 초마다 fsync — 문서상 최대 1 초 유실, redis.conf 주석은 fsync 가 느리면 2 초) / `no`(OS 에 맡김, 보통 30 초). `aof_delayed_fsync` 가 늘면 디스크가 느린 것.
- **kill -9 로는 everysec 유실을 재현할 수 없다**: Redis 는 응답을 보내기 전에 write(2) 로 커널 페이지 캐시에 넘기므로 프로세스만 죽으면 데이터는 남는다. 유실 창은 OS 크래시/전원 장애 기준이다.
- 잘린 AOF(`aof-load-truncated yes` 기본): 마지막 불완전 명령만 버리고 뜨면서 로그에 `!!! Warning: short read …`, `Truncating the AOF … at offset N` 을 남기고 **파일도 잘라 고친다**. `no` 면 `Unexpected end of file reading the append only file` 로 기동 거부 → `redis-check-aof --fix <manifest>`(대화형 `y`, "This will shrink the AOF"). 마지막이 아닌 incr 파일이 잘려 있으면 `Fatal error: the truncated file is not the last file`. 중간이 깨진 파일은 `--fix` 가 그 지점부터 끝까지 버린다.
- 재시작 시 **AOF 가 켜져 있으면 AOF 를 읽는다**(dump.rdb 가 있어도). 로그: `DB loaded from base file …`, `DB loaded from incr file …`.

### CONFIG SET 과 설정 파일
- RDB 만 쓰다가 AOF 로 바꾸는 올바른 순서: 라이브에서 `CONFIG SET appendonly yes` → rewrite 완료 확인(`aof_rewrite_in_progress 0`, `aof_last_bgrewrite_status ok`) → **`CONFIG REWRITE` 또는 설정 파일 수정** → 재시작. 이 레포의 compose 는 설정 파일을 읽기 전용으로 마운트해 CONFIG REWRITE 가 안 되므로, `kill -9` 뒤 재시작하면 `appendonly no` 로 떠서 dump.rdb 만 읽고 스냅샷 뒤 쓰기가 "유실" 됐다(appendonlydir 엔 멀쩡히 있었고 보조 서버로 복원됐다).
- 재시작은 CONFIG SET 으로 바꾼 모든 값을 초기화한다(이 레포의 테스트가 설정을 되돌리는 또 다른 이유).

### BACKUP (8.10)
- `BACKUP START`(AOF 꺼져 있어도 AOF 기계를 잠깐 빌려 base 를 만든다; `backupdirname`(기본 `backupdir`) 은 비어 있어야 하고 한 번에 하나) → `STATUS`(idle/pending/snapshotting/incrementing/sealed, RESP3 map) → incrementing 동안 쓰기가 incr 에 쌓임 → `BACKUP LIST`(base 경로) → `BACKUP SEAL`(incr 를 하드링크하고 manifest 에 `startoffset/endoffset` 기록) → `LIST` 가 3 파일 → 복사 → `BACKUP CLEANUP`(`backup-sealed-ttl` 로 자동 정리 가능). 복원은 시작 옵션 `preload-file aof:<manifest>`(또는 `rdb:<file>`) — seal 시점까지의 데이터(그 뒤 쓰기는 없음). 클러스터에선 노드별로 START 시점을 엇갈리게 해 fork 폭풍을 피한다.

### INFO persistence 에서 볼 것
`rdb_changes_since_last_save`, `rdb_bgsave_in_progress`, `rdb_last_bgsave_status`, `rdb_last_bgsave_time_sec`, `rdb_saves`, `rdb_last_cow_size`, `aof_enabled`, `aof_rewrite_in_progress/scheduled`, `aof_last_bgrewrite_status`, `aof_rewrites`, `aof_last_write_status`, `aof_current_size`/`aof_base_size`, `aof_delayed_fsync`, `loading`.

## 헷갈렸던 점 / 함정
- `BGSAVE` 직후 `rdb_changes_since_last_save` 는 0 이 아니라 "fork 이후 변경 수". 스냅샷은 fork 시점이다.
- `BGREWRITEAOF` 를 `appendonly no` 에서 쳐도 성공하고 appendonlydir 가 생긴다 — AOF 를 켠 게 아니다(`aof_enabled 0`).
- 잘린 AOF 를 기본 설정 서버가 한 번 읽으면 파일이 고쳐져 있어서, 그 뒤 `aof-load-truncated no` 실험이 "성공" 해 버린다. 순서를 바꿔야 한다.
- `docker exec` 의 text 모드는 `\r\n` 을 `\n` 으로 바꾼다. RESP 로그를 바이트로 보려면 `od -c`.
- `redis-check-aof --fix` 는 `y` 를 물어본다(`yes |`).

## 오해 → 실제
- 오해: 8.12 의 dump.rdb 매직은 `REDIS0012` → 실제: `REDIS0017`.
- 오해: `BGSAVE SCHEDULE` 은 BGSAVE 진행 중에도 예약된다 → 실제: `Background save already in progress`. AOF rewrite 중에만 예약.
- 오해: AOF everysec 이면 `kill -9` 직전 1 초의 쓰기를 잃는다 → 실제: 하나도 안 잃었다(write 는 즉시, fsync 만 1 초). 잃는 경우는 OS/전원 장애.
- 오해: AOF 를 켜 두면 재시작 뒤 당연히 그 데이터가 있다 → 실제: 설정 파일에 `appendonly yes` 가 없으면 RDB 만 읽는다. CONFIG REWRITE 를 빼먹는 게 사고의 원인.

## 대응 테스트
- [tests/test_09_persistence_rdb_aof.py](../tests/test_09_persistence_rdb_aof.py)

## 참고
- https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/
- https://redis.io/docs/latest/commands/bgsave/ , https://redis.io/docs/latest/commands/bgrewriteaof/ , https://redis.io/docs/latest/commands/shutdown/
- https://redis.io/docs/latest/commands/backup-start/ (BACKUP 패밀리, 8.10)
- https://raw.githubusercontent.com/redis/redis/8.2/redis.conf (SNAPSHOTTING / APPEND ONLY MODE 절)
