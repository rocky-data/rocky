#!/usr/bin/env bash
#
# The chart's serve.tlsTerminated, proved on a local cluster: a person with a
# `full` named token approves and applies a plan through the Ingress, from a
# browser session, and nothing but the ingress controller reaches the port.
#
#   IMAGE_REPO=rocky IMAGE_TAG=local ./deploy/helm/acceptance-tls-terminated.sh \
#     > deploy/helm/ACCEPTANCE-tls-terminated.txt 2>&1
#
# What it needs: helm, openssl, curl, jq, and a cluster kubectl points at with
#   - a network plugin that ENFORCES NetworkPolicy,
#   - ingress-nginx in the ingress-nginx namespace,
#   - an engine image newer than 1.98.0 that has `git`, already loaded. The
#     published image has none, and an approval needs it: build one as
#     docs/guides/kubernetes/ shows under "Approvals need git in the image".
# With minikube:
#   minikube start --cni=calico
#   minikube addons enable ingress
#   minikube image load rocky:local
#
# Section 4 has a control: with the NetworkPolicy deleted, the same probe gets
# through. So a timeout there is the policy and not a broken probe.
#
# What it CANNOT prove: that your cluster enforces the policy, or that no other
# policy admits more. It tests one node, where the kubelet and the pod share it.
#
# No secret is printed: this transcript is committed to a public repository.

set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.." || exit 1
CHART="deploy/helm/rocky"
RELEASE=rocky-tls
NS=rocky-tls-terminated
OTHER_NS=rocky-tls-other
HOST=rocky.acceptance.test
IMAGE_REPO="${IMAGE_REPO:-rocky}"
IMAGE_TAG="${IMAGE_TAG:?set IMAGE_TAG to an image that has --tls-terminated}"
STORAGE_CLASS="${STORAGE_CLASS:-standard}"
BUSYBOX=busybox:1.36
TLS_PORT=18443
HTTP_PORT=18081
SVC_PORT=18090

PASS=0
FAIL=0
PIDS=""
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
  local rc=$? pid
  for pid in $PIDS; do { kill "$pid" && wait "$pid"; } 2>/dev/null; done
  helm uninstall "$RELEASE" -n "$NS" >/dev/null 2>&1
  kubectl delete ns "$NS" "$OTHER_NS" --wait=false >/dev/null 2>&1
  kubectl delete pod -n ingress-nginx probe-none probe-both --ignore-not-found --wait=false >/dev/null 2>&1
  rm -rf "$WORK"
  exit $rc
}
trap cleanup EXIT

cat >"$WORK/values.yaml" <<YAML
image: {repository: "$IMAGE_REPO", tag: "$IMAGE_TAG", pullPolicy: Never}
existingSecret: {name: rocky-tokens, tokenFileKey: tokens.toml}
persistence: {storageClassName: "$STORAGE_CLASS"}
ingress:
  enabled: true
  className: nginx
  host: $HOST
  tls: [{hosts: [$HOST], secretName: rocky-tls-cert}]
serve:
  tlsTerminated:
    enabled: true
    acknowledge: the proxy terminates TLS and nothing else on the network reaches the port
    ingressController:
      namespaceLabels: {kubernetes.io/metadata.name: ingress-nginx}
      podLabels: {app.kubernetes.io/name: ingress-nginx}
extraEnv:
  - {name: GIT_CONFIG_COUNT, value: "1"}
  - {name: GIT_CONFIG_KEY_0, value: user.email}
  - {name: GIT_CONFIG_VALUE_0, value: rocky-server@example.com}
initContainers:
  - name: project
    image: $BUSYBOX
    command: ["sh", "-c"]
    args:
      - |
        mkdir -p /data/models /data/seeds
        cat > /data/rocky.toml <<'TOML'
        [adapter]
        type = "duckdb"
        path = "/data/w.duckdb"
        [pipeline.p]
        strategy = "full_refresh"
        [pipeline.p.source.discovery]
        adapter = "default"
        [pipeline.p.source.schema_pattern]
        prefix = "raw__"
        separator = "__"
        components = ["source"]
        [pipeline.p.target]
        catalog_template = "w"
        schema_template = "staging__{source}"
        [pipeline.p.target.governance]
        auto_create_schemas = true
        [policy]
        version = 1
        default_agent_effect = "require_review"
        TOML
        printf 'id\n1\n2\n' > /data/seeds/t.csv
        printf '[target]\nschema = "raw__a"\ntable = "t"\n' > /data/seeds/t.toml
        echo 'select id from raw__a.t' > /data/models/one.sql
        printf 'name = "one"\n[strategy]\ntype = "full_refresh"\n[target]\ncatalog = "w"\nschema = "main"\ntable = "one"\n' > /data/models/one.toml
    volumeMounts:
      - name: data
        mountPath: /data
  - name: seed
    image: "$IMAGE_REPO:$IMAGE_TAG"
    imagePullPolicy: Never
    args: ["seed"]
    volumeMounts:
      - name: data
        mountPath: /data
YAML

say "0  Provenance"
date -u +%Y-%m-%dT%H:%M:%SZ
helm version --short
kubectl version 2>/dev/null | grep -E '^(Client|Server) Version'
echo "image: $IMAGE_REPO:$IMAGE_TAG"
echo "commit: $(git rev-parse --short HEAD)"

say "1  Render"
render() { helm template "$RELEASE" "$CHART" -f "$WORK/values.yaml" "$@" 2>&1; }
count() { grep -c -- "$1" <<<"$OUT"; }
OUT="$(render)"
check "--tls-terminated is passed" 1 "$(count '^ *- --tls-terminated$')"
check "one NetworkPolicy" 1 "$(count '^kind: NetworkPolicy$')"
OUT="$(render --set serve.ui.enabled=false)"
check "UI off: --allowed-host is still passed" 1 "$(count '^ *- --allowed-host$')"
OUT="$(render --set serve.tlsTerminated.enabled=false)"
check "off: no --tls-terminated" 0 "$(count '^ *- --tls-terminated$')"
check "off: no NetworkPolicy" 0 "$(count '^kind: NetworkPolicy$')"

# refuses <name> <needle> <helm args...>
refuses() {
  local name="$1" needle="$2" out rc; shift 2
  out="$(render "$@")"; rc=$?
  if [ $rc -ne 0 ] && grep -qF -- "$needle" <<<"$out"; then
    printf '  PASS  %s\n' "$name"; PASS=$((PASS + 1))
  else
    printf '  FAIL  %s\n' "$name"; FAIL=$((FAIL + 1))
  fi
}
T=serve.tlsTerminated
refuses "refused: no token file" "needs existingSecret.tokenFileKey" --set existingSecret.tokenFileKey=
refuses "refused: no Ingress" "needs ingress.enabled" --set ingress.enabled=false
refuses "refused: no ingress.tls" "needs ingress.enabled" --set-json 'ingress.tls=[]'
refuses "refused: TLS for another host" "no ingress.tls entry lists" --set 'ingress.tls[0].hosts[0]=other.test'
refuses "refused: a TLS entry with no hosts" "no ingress.tls entry lists" --set-json 'ingress.tls=[{"secretName":"x"}]'
refuses "refused: NodePort" "It must be" --set service.type=NodePort
refuses "refused: LoadBalancer" "It must be" --set service.type=LoadBalancer
refuses "refused: no namespace labels" "needs the labels" --set-json "$T.ingressController.namespaceLabels=null"
refuses "refused: no pod labels" "needs the labels" --set-json "$T.ingressController.podLabels=null"
refuses "refused: acknowledge is empty" "is not the statement" --set "$T.acknowledge="
refuses "refused: acknowledge is another text" "is not the statement" --set "$T.acknowledge=true-enough"

say "2  Install"
# The secrets stay in this shell and in $WORK. None is printed.
PERSON="rocky_$(openssl rand -hex 32)"
AGENT="rocky_$(openssl rand -hex 32)"
entry() { # <name> <class> <secret>
  cat <<TOML
[[token]]
token_id = "$1-1"
name = "$1"
class = "$2"
scope = "full"
digest = "sha256:$(printf %s "$3" | openssl dgst -sha256 -r | cut -d' ' -f1)"
expires = "never"
revoked = false
TOML
}
{ entry alice human "$PERSON"; entry bot agent "$AGENT"; } >"$WORK/tokens.toml"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$HOST" \
  -addext "subjectAltName=DNS:$HOST" -keyout "$WORK/tls.key" -out "$WORK/tls.crt" 2>/dev/null
# Its admission webhook refuses the Ingress until the controller is up.
kubectl rollout status -n ingress-nginx deploy/ingress-nginx-controller --timeout=180s || exit 1
kubectl create namespace "$NS" >/dev/null || exit 1
kubectl create namespace "$OTHER_NS" >/dev/null || exit 1
kubectl create secret generic rocky-tokens -n "$NS" --from-file=tokens.toml="$WORK/tokens.toml" >/dev/null || exit 1
kubectl create secret tls rocky-tls-cert -n "$NS" --cert="$WORK/tls.crt" --key="$WORK/tls.key" >/dev/null || exit 1
helm install "$RELEASE" "$CHART" -n "$NS" -f "$WORK/values.yaml" >/dev/null || exit 1
# The probe pods of section 4, started here so they are ready by then.
CTRL="app.kubernetes.io/name=ingress-nginx"
start_probe() { # <namespace> <pod name> <labels>
  kubectl run "$2" -n "$1" --image="$BUSYBOX" --restart=Never --labels="$3" -- sleep 600 >/dev/null
}
start_probe "$NS" probe-same app=probe
start_probe "$OTHER_NS" probe-label "$CTRL"
start_probe ingress-nginx probe-none app=probe
# No component label, so the controller's own Service does not select it.
start_probe ingress-nginx probe-both "$CTRL"
kubectl rollout status "deploy/$RELEASE" -n "$NS" --timeout=180s
check "the pod is Ready with a full entry: probes pass the policy" 0 $?

say "3  Through the Ingress, over https"
kubectl port-forward -n ingress-nginx svc/ingress-nginx-controller "$TLS_PORT:443" "$HTTP_PORT:80" >/dev/null 2>&1 &
PIDS="$PIDS $!"
# The certificate is checked, and the Host the server sees has no port.
ing() {
  curl -s --max-time 20 --cacert "$WORK/tls.crt" \
    --connect-to "$HOST:443:127.0.0.1:$TLS_PORT" --connect-to "$HOST:80:127.0.0.1:$HTTP_PORT" "$@"
}
code() { ing -o /dev/null -w '%{http_code}' "$@"; }
# The token goes to curl on stdin, never on a command line.
as() { ing -H @- "${@:2}" <<<"Authorization: Bearer $1"; }
for _ in $(seq 1 60); do
  [ "$(code "https://$HOST/api/v1/health")" = 200 ] && break
  sleep 1
done
check "health" 200 "$(code "https://$HOST/api/v1/health")"
check "no token" 401 "$(code "https://$HOST/api/v1/meta")"
check "plain http is redirected" 308 "$(code "http://$HOST/api/v1/meta")"

# finish <job submit response>: poll the job, print its final document.
finish() {
  local id doc
  id="$(jq -r '.job_id // empty' <<<"$1")"
  [ -n "$id" ] || { echo "$1"; return; }
  for _ in $(seq 1 60); do
    doc="$(as "$PERSON" "https://$HOST/api/v1/jobs/$id")"
    case "$(jq -r .state <<<"$doc")" in running | queued) sleep 1 ;; *) break ;; esac
  done
  echo "$doc"
}
# An agent's plan, because a person's own plan needs no approval.
PLAN="$(finish "$(as "$AGENT" -X POST "https://$HOST/api/v1/jobs/plan")")"
check "an agent's token plans" succeeded "$(jq -r '.state // .error' <<<"$PLAN")"
PLAN_ID="$(jq -r '[.. | .plan_id? // empty] | first // empty' <<<"$PLAN")"
BODY="{\"plan_id\":\"$PLAN_ID\"}"
check "the agent cannot approve it" agent_token_cannot_approve \
  "$(as "$AGENT" -H 'Content-Type: application/json' -d "$BODY" "https://$HOST/api/v1/jobs/approve" | jq -r '.code // .error.code // .error')"

# A browser session: the sign-in form, then writes with the cookie, the page's
# Origin and X-Rocky-UI.
printf 't=%s' "$PERSON" >"$WORK/form"
check "sign-in at /login" 303 \
  "$(code -c "$WORK/jar" -H "Origin: https://$HOST" --data-binary @"$WORK/form" "https://$HOST/login")"
ui() {
  ing -b "$WORK/jar" -H "Origin: https://$HOST" -H 'X-Rocky-UI: 1' -H 'Content-Type: application/json' "$@"
}
submit() { finish "$(ui -d "$BODY" "https://$HOST/api/v1/jobs/$1")"; }
# The project's [policy] makes an agent's apply wait for a review.
agent_apply() {
  finish "$(as "$AGENT" -H 'Content-Type: application/json' -d "$BODY" "https://$HOST/api/v1/jobs/apply")"
}
JOB="$(agent_apply)"
check "the agent's apply is refused before the approval" failed "$(jq -r '.state // .error' <<<"$JOB")"
check "for the review it lacks" yes "$(jq -r '.error | tostring | if test("requires human review") then "yes" else . end' <<<"$JOB")"
JOB="$(submit approve)"
check "a person approves it from the browser session" succeeded "$(jq -r '.state // .error' <<<"$JOB")"
check "the approval names the person" alice "$(jq -r .actor.name <<<"$JOB")"
check "the agent's apply then works" succeeded "$(agent_apply | jq -r '.state // .error')"
check "a person applies from the browser session" succeeded "$(submit apply | jq -r '.state // .error')"

say "4  Nothing else reaches the port"
# Each pod asks the health route, which needs no token and accepts any Host. So
# only the network can refuse it.
URL="http://$RELEASE.$NS.svc.cluster.local:8080/api/v1/health"
# probe <namespace> <pod name>: reached or blocked
probe() {
  kubectl wait -n "$1" --for=condition=Ready "pod/$2" --timeout=120s >/dev/null 2>&1 || { echo "no pod"; return; }
  # The name must resolve, or "blocked" would mean a DNS failure.
  kubectl exec -n "$1" "$2" -- nslookup "$RELEASE.$NS.svc.cluster.local" >/dev/null 2>&1 || { echo "no dns"; return; }
  ask "$1" "$2"
}
ask() {
  if kubectl exec -n "$1" "$2" -- wget -q -T 5 -O- "$URL" >/dev/null 2>&1; then echo reached; else echo blocked; fi
}
check "a pod in the same namespace" blocked "$(probe "$NS" probe-same)"
check "a pod in another namespace with the controller's labels" blocked "$(probe "$OTHER_NS" probe-label)"
check "a pod in the controller's namespace without its labels" blocked "$(probe ingress-nginx probe-none)"
check "a pod with both" reached "$(probe ingress-nginx probe-both)"
kubectl delete networkpolicy "$RELEASE" -n "$NS" >/dev/null
for _ in 1 2 3 4 5 6; do
  GOT="$(ask "$NS" probe-same)"
  [ "$GOT" = reached ] && break
done
check "control: without the policy the same pod gets through" reached "$GOT"

say "5  UI off: the Host check stays on"
helm upgrade "$RELEASE" "$CHART" -n "$NS" -f "$WORK/values.yaml" --set serve.ui.enabled=false >/dev/null
kubectl rollout status "deploy/$RELEASE" -n "$NS" --timeout=180s
kubectl port-forward -n "$NS" "svc/$RELEASE" "$SVC_PORT:8080" >/dev/null 2>&1 &
PIDS="$PIDS $!"
direct() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 -H @- "$@" <<<"Authorization: Bearer $PERSON"; }
for _ in $(seq 1 30); do
  [ "$(direct "http://127.0.0.1:$SVC_PORT/api/v1/health")" = 200 ] && break
  sleep 1
done
check "another Host is refused" 421 "$(direct -H 'Host: evil.example' "http://127.0.0.1:$SVC_PORT/api/v1/meta")"
check "the Ingress host is accepted" 200 "$(direct -H "Host: $HOST" "http://127.0.0.1:$SVC_PORT/api/v1/meta")"

say "Result"
echo "$PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
