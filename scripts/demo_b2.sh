#!/usr/bin/env bash
# Live demo helper for B2 (team addition). Usage:
#   scripts/demo_b2.sh break    # apply the broken override (run ~2 min before presenting)
#   scripts/demo_b2.sh show     # label + /health + /ready + /score, one screen
#   scripts/demo_b2.sh repair   # redeploy base config, wait for healthy, then show
set -uo pipefail
cd "$(dirname "$0")/.."
C="docker/compose.yaml"
BODY='{"midprice_returns":0.001,"spread_normalized":0.0002,"order_book_imbalance":0.1,"trade_intensity":12}'
show() {
  echo; echo "Docker label : $(docker compose -f $C ps scorer --format '{{.Status}}')"
  echo "MODEL_PATH   : $(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' scorer | grep MODEL_PATH | cut -d= -f2)"
  echo "GET  /health : $(curl -s -w '  [HTTP %{http_code}]' http://localhost:8000/health | tr -d '\n')"
  echo "GET  /ready  : $(curl -s -w '  [HTTP %{http_code}]' http://localhost:8000/ready | tr -d '\n')"
  echo "POST /score  : $(curl -s -w '  [HTTP %{http_code}]' -X POST http://localhost:8000/score -H 'Content-Type: application/json' -d "$BODY" | tr -d '\n')"
  echo
}
case "${1:-show}" in
  break)  docker compose -f $C -f docker/compose.b2-broken.yaml up -d scorer >/dev/null 2>&1
          sleep 4; echo "Broken override applied. Wait ~60 s for Docker to mark it unhealthy."; show ;;
  repair) docker compose -f $C up -d --force-recreate scorer >/dev/null 2>&1
          for i in $(seq 1 30); do [ "$(docker inspect -f '{{.State.Health.Status}}' scorer)" = healthy ] && break; sleep 1; done
          echo "Base config redeployed."; show ;;
  show)   show ;;
  *) echo "usage: $0 break|show|repair"; exit 1 ;;
esac
