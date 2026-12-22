#!/usr/bin/env bash
#
# The chart's named-token file, proved on a local cluster: the server accepts
# the owner and mode of the mounted Secret, a revocation reaches it, and a `full`
# entry added while it runs closes it to every named token.
#
#   IMAGE_REPO=rocky IMAGE_TAG=local ./deploy/helm/acceptance-token-file.sh \
#     > deploy/helm/ACCEPTANCE-token-file.txt 2>&1
#
# What it needs: a cluster kubectl points at, helm, openssl, curl, and an engine
# image that has `rocky serve --token-file` (newer than 1.98.0), already loaded
# into the cluster (`minikube image load rocky:local`).
#
# It is separate from acceptance.sh, which tests the chart's default image.
#
# No secret is printed: this transcript is committed to a public repository.

set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1
CHART="deploy/helm/rocky"
RELEASE=rocky-tok
NS=rocky-token-file
IMAGE_REPO="${IMAGE_REPO:-rocky}"
IMAGE_TAG="${IMAGE_TAG:?set IMAGE_TAG to an image that has --token-file}"
STORAGE_CLASS="${STORAGE_CLASS:-standard}"
BUSYBOX=busybox:1.36
PORT=18089

PASS=0
FAIL=0
PF=""
WORK="$(mktemp -d)"

say() { printf '\n== %s\n' "$*"; }
check() {
  if [ "$2" = "$3" ]; then
    printf '  PASS  %s  (%s)\n' "$1" "$3"; PASS=$((PASS + 1))
  else
    printf '  FAIL  %s  expected %s, got %s\n' "$1" "$2" "$3"; FAIL=$((FAIL + 1))
  fi
}
cleanup() {
  local rc=$?
  [ -n "$PF" ] && { kill "$PF" && wait "$PF"; } 2>/dev/null
  helm uninstall "$RELEASE" -n "$NS" >/dev/null 2>&1
  kubectl delete ns "$NS" >/dev/null 2>&1
  rm -rf "$WORK"
  exit $rc
}
trap cleanup EXIT

ARGS=(--set existingSecret.name=rocky-tokens
  --set existingSecret.tokenFileKey=tokens.toml
  --set persistence.storageClassName="$STORAGE_CLASS")

say "0  Provenance"
date -u +%Y-%m-%dT%H:%M:%SZ
helm version --short
kubectl version --client=true 2>/dev/null | head -1
echo "image: $IMAGE_REPO:$IMAGE_TAG"
echo "commit: $(git rev-parse --short HEAD)"

say "1  Render"
OUT="$(helm template "$RELEASE" "$CHART" "${ARGS[@]}")"
count() { grep -c -- "$1" <<<"$OUT"; }
check "--token-file is passed" 1 "$(count '^ *- --token-file$')"
check "no subPath" 0 "$(count '^ *subPath:')"
check "no ROCKY_SERVE_TOKEN" 0 "$(count 'ROCKY_SERVE_TOKEN')"
check "no --token-scope" 0 "$(count '^ *- --token-scope$')"

# refuses <name> <needle> <helm args...>
refuses() {
  local name="$1" needle="$2" out rc; shift 2
  out="$(helm template "$RELEASE" "$CHART" "${ARGS[@]}" "$@" 2>&1)"; rc=$?
  if [ $rc -ne 0 ] && grep -qF -- "$needle" <<<"$out"; then
    printf '  PASS  %s\n' "$name"; PASS=$((PASS + 1))
  else
    printf '  FAIL  %s\n' "$name"; FAIL=$((FAIL + 1))
  fi
}
for var in ROCKY_SERVE_TOKEN ROCKY_SERVE_TOKEN_SCOPE; do
  refuses "extraEnv $var is refused" "extraEnv sets $var" \
    --set "extraEnv[0].name=$var" --set "extraEnv[0].value=x"
done
refuses "resident without a webhook secret, UI off" "webhookSecretKey" \
  --set scheduling.mode=resident --set serve.ui.enabled=false

say "2  Install"
# The secrets stay in this shell and in $WORK. Neither is printed.
SECRET="rocky_$(openssl rand -hex 32)"
WRONG="rocky_$(openssl rand -hex 32)"
DIGEST="$(printf %s "$SECRET" | openssl dgst -sha256 -r | cut -d' ' -f1)"
entry() { # <revoked> [scope]
  cat <<TOML
[[token]]
token_id = "acceptance"
name = "acceptance"
class = "human"
scope = "${2:-read-only}"
digest = "sha256:$DIGEST"
expires = "never"
revoked = $1
TOML
}
secret() { # <revoked> [scope]
  entry "$@" >"$WORK/tokens.toml"
  kubectl create secret generic rocky-tokens -n "$NS" \
    --from-file=tokens.toml="$WORK/tokens.toml" --from-literal=other=not-mounted \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
}
cat >"$WORK/values.yaml" <<YAML
initContainers:
  - name: project
    image: $BUSYBOX
    command: ["sh", "-c"]
    args:
      - |
        mkdir -p /data/models
        printf '[adapter.db]\ntype = "duckdb"\npath = "/data/w.duckdb"\n' > /data/rocky.toml
    volumeMounts:
      - name: data
        mountPath: /data
YAML
# Stop here: every later row would fail for this reason, not for the chart's.
kubectl create namespace "$NS" >/dev/null || exit 1
secret false
helm install "$RELEASE" "$CHART" -n "$NS" "${ARGS[@]}" -f "$WORK/values.yaml" \
  --set image.repository="$IMAGE_REPO" --set image.tag="$IMAGE_TAG" \
  --set image.pullPolicy=Never --set probes.readiness.periodSeconds=2 >/dev/null || exit 1
kubectl rollout status "deploy/$RELEASE" -n "$NS" --timeout=180s
check "the pod starts with the token file" 0 $?

say "3  Owner and mode of the mount"
# The Rocky image has no shell. This pod mounts the same Secret the same way,
# under the same securityContext.
kubectl apply -n "$NS" -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: look
spec:
  restartPolicy: Never
  securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532}
  containers:
    - name: look
      image: $BUSYBOX
      command: ["sh", "-c", "ls -lnd / /etc /etc/rocky /etc/rocky/tokens; ls -lnaR /etc/rocky/tokens"]
      volumeMounts: [{name: t, mountPath: /etc/rocky/tokens, readOnly: true}]
  volumes:
    - name: t
      secret: {secretName: rocky-tokens, defaultMode: 0440, items: [{key: tokens.toml, path: tokens.toml}]}
YAML
kubectl wait -n "$NS" --for=jsonpath='{.status.phase}'=Succeeded pod/look --timeout=120s >/dev/null
kubectl logs -n "$NS" look

say "4  The server reads it"
forward() {
  [ -n "$PF" ] && { kill "$PF" && wait "$PF"; } 2>/dev/null
  kubectl port-forward -n "$NS" "svc/$RELEASE" "$PORT:8080" >/dev/null 2>&1 &
  PF=$!
  for _ in $(seq 1 30); do
    [ "$(code /api/v1/health)" = 200 ] && return 0
    sleep 1
  done
  return 1
}
code() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 "${@:2}" "http://127.0.0.1:$PORT$1"; }
# The token goes to curl on stdin, never on a command line.
as() { code "$2" -H @- "${@:3}" <<<"Authorization: Bearer $1"; }
forward
check "the named token reads the API" 200 "$(as "$SECRET" /api/v1/meta)"
check "a token that is not in the file" 401 "$(as "$WRONG" /api/v1/meta)"
check "no token" 401 "$(code /api/v1/meta)"
check "a read-only entry cannot write" 403 "$(as "$SECRET" /api/v1/jobs/run -X POST)"

say "5  A revocation reaches the running pod"
# The uid AND the restart count. A container restart keeps the pod's uid, and a
# replaced pod starts again at zero restarts.
pod() { # <jsonpath under the first pod>
  kubectl get pod -n "$NS" -l app.kubernetes.io/instance="$RELEASE" -o jsonpath="{.items[0]$1}"
}
restarts() { pod '.status.containerStatuses[?(@.name=="rocky")].restartCount'; }
# until_status <expected>: poll until the named token gets this status.
until_status() {
  local start=$SECONDS
  STATUS=""
  while [ $((SECONDS - start)) -lt 180 ]; do
    STATUS="$(as "$SECRET" /api/v1/meta)"
    [ "$STATUS" = "$1" ] && break
    sleep 3
  done
  WAITED=$((SECONDS - start))
}
# A changed annotation makes the kubelet sync the pod now. Only 5b uses it: the
# revocation above waits for the kubelet's own sync, as an operator would.
nudge() {
  kubectl annotate pod -n "$NS" -l app.kubernetes.io/instance="$RELEASE" --overwrite "nudge=$RANDOM$SECONDS" >/dev/null
}
BEFORE="$(pod .metadata.uid)"
secret true
until_status 401
check "the revoked token is refused" 401 "$STATUS"
echo "  after ${WAITED}s"
# An empty uid must not equal an empty uid.
check "the same pod" "${BEFORE:-no pod before}" "$(pod .metadata.uid)"
check "without a restart" 0 "$(restarts)"

say "5b  A full entry added while the pod runs"
secret false; nudge
until_status 200
check "the token works again" 200 "$STATUS"
secret false full; nudge
until_status 401
check "every named token is refused" 401 "$STATUS"
LOG="$(kubectl logs -n "$NS" "deploy/$RELEASE" -c rocky 2>&1)"
# shellcheck disable=SC2016  # the backticks are the server's own text
check "the log names the scope" yes "$(grep -qF 'has scope `full`' <<<"$LOG" && echo yes || echo no)"
# Longer than readiness needs to fail: 3 failures, 2 s apart in this install.
sleep 15
check "the pod stays Ready" True "$(pod '.status.conditions[?(@.type=="Ready")].status')"
check "without a restart" 0 "$(restarts)"

say "6  Control: a group-writable mount is refused"
# The same install with one bit changed. If this pod started, the rows above
# would prove nothing about the mode.
secret false
kubectl patch deploy "$RELEASE" -n "$NS" --type=json -p \
  '[{"op":"replace","path":"/spec/template/spec/volumes/1/secret/defaultMode","value":432}]' >/dev/null
LOG=""
for _ in $(seq 1 60); do
  LOG="$(kubectl logs -n "$NS" "deploy/$RELEASE" -c rocky 2>&1)"
  grep -qF 'can be changed by' <<<"$LOG" && break
  sleep 3
done
grep -F 'can be changed by' <<<"$LOG" | head -3
check "the server refuses mode 0660" yes "$(grep -qF 'can be changed by' <<<"$LOG" && echo yes || echo no)"

say "Result"
echo "$PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
