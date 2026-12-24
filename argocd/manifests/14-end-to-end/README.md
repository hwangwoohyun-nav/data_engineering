# 14 종합 실습 파일

```
repo/                      # Gitea 에 올라가는 GitOps 저장소 내용
├── apps/web/base/         # Deployment(progressDeadline 30s) + Service + PostSync smoke-test Job
├── apps/web/overlays/dev/ # images newTag, replicas 1
├── apps/web/overlays/prod/#            replicas 2
└── envs/{dev,prod}/config.yaml  # ApplicationSet git 파일 생성기 입력 (env, namespace)
project.yaml               # AppProject learn-14: 이 저장소 + NS_PREFIX-* 네임스페이스 + Namespace 생성 허용
appset.yaml                # ApplicationSet: 환경마다 자동 sync(prune, selfHeal) + CreateNamespace 앱
```

시나리오: ApplicationSet 으로 dev/prod 생성 → Git webhook → dev 이미지 태그 변경이 자동 배포 → prod 승격 → 잘못된 태그는 Degraded 로 sync 실패 → `git revert` 로 복구.
