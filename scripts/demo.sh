#!/usr/bin/env bash
# Demonstração completa pela linha de comando.
#   Local (2 réplicas):  ./scripts/demo.sh http://127.0.0.1:5001 http://127.0.0.1:5002
#   Kubernetes:          ./scripts/demo.sh http://127.0.0.1:8080      (Service "chat"; o
#                        kube-proxy balanceia as conexões entre os Pods)
# Requer: bash, curl, python3.
set -u
A="${1:-${BASE_A:-http://127.0.0.1:5001}}"
B="${2:-${BASE_B:-$A}}"
WAIT_OFFLINE="${WAIT_OFFLINE:-60}"       # segundos máx. esperando o "offline" (TTL padrão = 30s)

TMP="$(mktemp -d)"; PIDS=(); FAILS=0
cleanup() { for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null; done; rm -rf "$TMP"; }
trap cleanup EXIT

say()  { printf '\n\033[1;34m== %s\033[0m\n' "$*"; }
ok()   { printf '  \033[32m✔ %s\033[0m\n' "$*"; }
fail() { printf '  \033[31m✘ %s\033[0m\n' "$*"; FAILS=$((FAILS+1)); }
jget() { python3 -c "import sys,json; print(json.load(sys.stdin)['$1'])"; }
wait_grep() {  # wait_grep <arquivo> <regex> <timeout>
  local end=$((SECONDS+$3))
  while (( SECONDS < end )); do grep -Eq "$2" "$1" 2>/dev/null && return 0; sleep 0.3; done
  return 1
}
post() { curl -s -X POST "$1" -H 'Content-Type: application/json' "${@:3}" -d "$2"; }

say "1. Criar sala (via $A)"
ROOM=$(post "$A/rooms" '{"name":"demo-sd"}' | jget id) || { echo "falha ao criar sala"; exit 1; }
echo "  sala: $ROOM"

say "2. Abrir duas conexões SSE: alice em $A, bob em $B"
curl -sN --max-time 600 "$A/rooms/$ROOM/events" > "$TMP/alice.log" & PIDS+=($!)
curl -sN --max-time 600 "$B/rooms/$ROOM/events" > "$TMP/bob.log"   & PIDS+=($!)
wait_grep "$TMP/alice.log" '^event: presence' 5 && wait_grep "$TMP/bob.log" '^event: presence' 5 \
  && ok "duas conexões SSE abertas" || fail "SSE não conectou"
echo "  réplica de alice: $(grep -m1 -o '"instance":"[^"]*"' "$TMP/alice.log")"
echo "  réplica de bob:   $(grep -m1 -o '"instance":"[^"]*"' "$TMP/bob.log")"

say "3. Heartbeats (alice a cada 10s em background; bob só uma vez)"
hb() { post "$1/rooms/$ROOM/heartbeat" "{\"user\":\"$2\"}" >/dev/null; }
hb "$A" alice; hb "$B" bob
( while true; do sleep 10; hb "$A" alice; done ) & PIDS+=($!)
wait_grep "$TMP/alice.log" '"status":"online".*"user":"bob"|"user":"bob".*"status":"online"' 5 \
  && ok "alice viu bob ficar online (presença entre réplicas)" || fail "presença online não chegou"
echo "  online agora: $(curl -s "$A/rooms/$ROOM/presence")"

say "4. alice envia mensagem por A; bob (conectado em B) deve receber"
MSG=$(post "$A/rooms/$ROOM/messages" '{"user":"alice","text":"Ola Bob, sou a Alice"}' \
      -H 'Idempotency-Key: demo-key-1')
MID=$(echo "$MSG" | jget id); echo "  resposta: $MSG"
wait_grep "$TMP/bob.log" 'Ola Bob, sou a Alice' 5 && ok "bob recebeu a mensagem em tempo real" \
  || fail "bob NÃO recebeu a mensagem"

say "5. Idempotência: reenvio com a mesma Idempotency-Key"
CODE=$(curl -s -o "$TMP/dup.json" -w '%{http_code}' -X POST "$B/rooms/$ROOM/messages" \
       -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-key-1' \
       -d '{"user":"alice","text":"Ola Bob, sou a Alice"}')
[[ "$CODE" == 200 && "$(jget id < "$TMP/dup.json")" == "$MID" ]] \
  && ok "retentativa devolveu a mesma mensagem (HTTP 200, id=$MID), sem duplicata" \
  || fail "idempotência falhou (HTTP $CODE)"

say "6. bob responde; alice recebe"
post "$B/rooms/$ROOM/messages" '{"user":"bob","text":"Oi Alice, recebi!"}' >/dev/null
wait_grep "$TMP/alice.log" 'Oi Alice, recebi!' 5 && ok "alice recebeu a resposta de bob" || fail "alice não recebeu"

say "7. Exclusão: só o autor apaga (tentativa de bob deve dar 403)"
C=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$B/rooms/$ROOM/messages/$MID?user=bob")
[[ "$C" == 403 ]] && ok "bob não pode apagar mensagem da alice (403)" || fail "esperava 403, veio $C"
C=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "$B/rooms/$ROOM/messages/$MID?user=alice")
[[ "$C" == 200 ]] && ok "alice apagou a própria mensagem (via $B)" || fail "exclusão falhou ($C)"
wait_grep "$TMP/alice.log" '^event: delete' 5 && wait_grep "$TMP/bob.log" '^event: delete' 5 \
  && ok "evento delete chegou às duas conexões" || fail "delete não propagou"
echo "  histórico (tombstone mantém a posição):"; curl -s "$A/rooms/$ROOM/messages"; echo

say "8. Bob para de enviar heartbeat; aguardando evento offline (TTL 30s + varredura)"
START=$SECONDS
if wait_grep "$TMP/alice.log" '"status":"offline"' "$WAIT_OFFLINE"; then
  ok "evento offline recebido por alice após $((SECONDS-START))s"
else fail "evento offline não chegou em ${WAIT_OFFLINE}s"; fi
wait_grep "$TMP/bob.log" '"status":"offline"' 5 && ok "...e também pela conexão em B"
sleep 6   # janela para detectar duplicatas
N=$(grep -c '"status":"offline"' "$TMP/alice.log")
[[ "$N" == 1 ]] && ok "offline emitido exatamente 1 vez (mesmo com várias réplicas varrendo)" \
  || fail "offline emitido $N vezes"

echo; (( FAILS == 0 )) && { printf '\033[1;32mDEMO OK\033[0m\n'; exit 0; } \
                       || { printf '\033[1;31mDEMO COM %d FALHA(S)\033[0m\n' "$FAILS"; exit 1; }
