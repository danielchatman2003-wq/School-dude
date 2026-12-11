#!/bin/bash
# How close is this server to Kalshi? Prints TCP connect / TLS / total times (5 tries each).
for h in external-api.kalshi.com external-api-ws.kalshi.com api.elections.kalshi.com; do
  echo "== $h"
  for i in 1 2 3 4 5; do
    curl -o /dev/null -s -w "  tcp %{time_connect}s  tls %{time_appconnect}s  total %{time_total}s\n" \
      "https://$h/trade-api/v2/exchange/status"
  done
done
