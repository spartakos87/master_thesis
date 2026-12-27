#!/usr/bin/env bash
# Two-host lab. Run through Bash on Linux, macOS or an Ubuntu VM.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
lab=${REPLAY_HOME:-"$HOME/.varis-replay"}
client="$lab/client"
server="$lab/server"
port=28883

fail() { printf '%s\n' "$*" >&2; exit 1; }

# Only the client/ directory travels to the traffic generator.
issue_pair() {
  local name=$1 dir=$2 purpose=$3 serial=$4
  openssl ecparam -name prime256v1 -genkey -noout -out "$dir/$name.key"
  openssl req -new -subj "/CN=$name" -key "$dir/$name.key" -out "$lab/$name.csr"
  {
    echo 'basicConstraints=critical,CA:FALSE'
    echo 'keyUsage=critical,digitalSignature'
    echo "extendedKeyUsage=$purpose"
    if [[ $purpose == serverAuth ]]; then echo "subjectAltName=IP:$ip"; fi
  } > "$lab/$name.ext"
  openssl x509 -req -in "$lab/$name.csr" -CA "$server/ca.crt" -CAkey "$lab/ca.key" \
    -set_serial "$serial" -days 90 -sha256 -extfile "$lab/$name.ext" -out "$dir/$name.crt"
}

setup_lab() {
  [[ ! -e "$lab" ]] || fail "Incomplete lab or different role. Choose a fresh REPLAY_HOME."
  mkdir -p "$server" "$client"
  cat > "$lab/ca.cnf" <<'CA'
[req]
distinguished_name=dn
x509_extensions=ca
[dn]
[ca]
basicConstraints=critical,CA:TRUE,pathlen:0
keyUsage=critical,keyCertSign,cRLSign
subjectKeyIdentifier=hash
CA
  openssl ecparam -name prime256v1 -genkey -noout -out "$lab/ca.key"
  openssl req -new -x509 -days 91 -sha256 -key "$lab/ca.key" -config "$lab/ca.cnf" \
    -subj '/CN=Meter replay lab' -out "$server/ca.crt"
  issue_pair server "$server" serverAuth 2
  issue_pair client "$client" clientAuth 3
  cp "$server/ca.crt" "$client/ca.crt"
  printf '%s\n' "$url" > "$client/broker"
}

start_broker() {
  local ip=$1 backend=$2 bind octet url
  [[ $ip =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || fail "Use the broker laptop's LAN IPv4 address."
  for octet in ${ip//./ }; do
    [[ $octet == 0 || $octet != 0* ]] && (( 10#$octet <= 255 )) || fail "Invalid IPv4 address."
  done
  [[ $ip != 0.* ]] || fail "Choose one interface, not a wildcard."
  case $backend in
    native) command -v mosquitto >/dev/null || fail "Install Mosquitto or use docker."
            bind=" $ip" ;;
    docker) command -v docker >/dev/null || fail "Install Docker or use native."
            bind="" ;;
    *) fail "Choose native or docker." ;;
  esac
  command -v openssl >/dev/null || fail "OpenSSL is required on the broker laptop."
  url="ssl://$ip:$port"
  if [[ ! -f "$client/broker" ]]; then setup_lab; fi
  [[ $(cat "$client/broker") == "$url" && -r "$server/server.key" ]] ||
    fail "Wrong IP or role. Use the original IP or a fresh REPLAY_HOME."
  openssl verify -CAfile "$server/ca.crt" "$server/server.crt" "$client/client.crt"
  cat > "$server/acl" <<'ACL'
user client
topic readwrite research/control/v1/+/+
topic readwrite research/power/v1/+/adaptive
topic readwrite research/power/v1/+/raw
topic readwrite research/power/v1/+/micro
topic readwrite research/power/v1/+/hybrid
topic readwrite research/power/v1/+/batch
topic readwrite research/energy/v1/+/interval
ACL
  cat > "$server/mosquitto.conf" <<CONF
listener $port$bind
cafile ca.crt
certfile server.crt
keyfile server.key
require_certificate true
use_identity_as_username true
allow_anonymous false
acl_file acl
persistence false
set_tcp_nodelay true
max_queued_messages 100000
max_inflight_messages 500
log_type error
log_type warning
CONF
  printf 'Broker %s\nCopy only %s to the generator over SSH.\n' "$url" "$client"
  cd "$server"
  if [[ $backend == native ]]; then
    printf 'Open file limit: %s\n' "$(ulimit -n)"
    echo "$$" > ../broker.pid
    exec mosquitto -c mosquitto.conf
  fi
  echo docker > ../broker.pid
  exec docker run --rm --name varis-replay-lan --ulimit nofile=65536:65536 \
    --user "$(id -u):$(id -g)" -v "$PWD:/lab:ro" -w /lab -p "$ip:$port:$port" \
    --entrypoint mosquitto eclipse-mosquitto:2.0.21 -c mosquitto.conf
}

load_client() {
  [[ -f "$client/broker" ]] || fail "Copy the broker's client directory into $lab first."
  export MQTT_TLS_DIR="$client"
  MQTT_TEST_BROKER=$(cat "$client/broker")
  [[ $MQTT_TEST_BROKER == ssl://* ]] || fail "Expected ssl:// in the client bundle."
  export MQTT_TEST_BROKER
  printf 'Broker %s. Open file limit: %s\n' "$MQTT_TEST_BROKER" "$(ulimit -n)" >&2
}

case ${1:-} in
  broker) start_broker "${2:-}" "${3:-docker}" ;;
  dashboard|dashboard-down)
       mkdir -p ../runs/lan-view
       if [[ ! -e ../runs/lan-view/metrics.prom ]]; then
         echo 'replay_active 0' > ../runs/lan-view/metrics.prom
       fi
       LAN_UID=$(id -u)
       LAN_GID=$(id -g)
       LAN_ADMIN=$(openssl rand -hex 24)
       export LAN_UID LAN_GID LAN_ADMIN
       if [[ $1 == dashboard ]]; then
         docker compose -f monitor/compose.yaml up -d
         echo 'Grafana http://127.0.0.1:3311/d/meter-replay'
       else
         docker compose -f monitor/compose.yaml down
       fi ;;
  stack|quota-stack|stack-down)
       [[ -f "$lab/client/broker" ]] || fail "Start the LAN broker first."
       mkdir -p ../runs/replay
       [[ -f "$lab/study-password" ]] || openssl rand -hex 24 > "$lab/study-password"
       STUDY_PASSWORD=$(cat "$lab/study-password")
       export STUDY_PASSWORD
       if [[ $1 != stack-down ]]; then
         compose=(docker compose -f study_stack.yaml)
         if [[ $1 == quota-stack ]]; then compose+=(-f quota.yaml); fi
         "${compose[@]}" build jobmanager
         "${compose[@]}" up -d
         docker compose -f study_stack.yaml cp jobmanager:/opt/fleet.jar ../runs/replay/fleet.jar
         python3 stream_study.py
       else
         docker compose -f study_stack.yaml down
       fi ;;
  report) shift
       exec python3 paper_report.py "$@" ;;
  calibrate) shift
       exec python3 cost_fit.py "$@" ;;
  fit) shift
       exec python3 resource_fit.py "$@" ;;
  study) shift
       exec python3 campaign.py --study "$@" ;;
  suite) shift
         exec python3 campaign.py "$@" ;;
  check) load_client
         exec go test -count=1 -run '^TestBroker$' -v . ;;
  run) shift
       load_client
       mkdir -p ../runs/replay
       out=$(mktemp -d ../runs/replay/lan.XXXXXXXX)
       printf 'Results: %s/%s\n' "$PWD" "$out" >&2
       go build -o ../runs/replay/fleet .
       ../runs/replay/fleet "$@" -broker "$MQTT_TEST_BROKER" | tee "$out/summary.json" ;;
  *) fail "Usage: bash lan.sh broker IP [docker|native] | check | run [replay flags] | suite [campaign flags] | study [--profile iot-pilot|full|e17] | report DIR | calibrate | fit | quota-stack | stack | stack-down | dashboard | dashboard-down" ;;
esac
