#!/usr/bin/env bash
# Teste ponta a ponta contra o ambiente no ar (docker compose up).
# Cobre: cadastro, login, rota protegida, upload de 2 vídeos ao mesmo tempo,
# processamento, download do zip, vídeo inválido -> ERRO -> e-mail no Mailpit.
set -euo pipefail

API=${API:-http://localhost:8080}
MAILPIT=${MAILPIT:-http://localhost:8025}
AMOSTRA=${AMOSTRA:-testdata/amostra.mp4}
EMAIL="smoke-$(date +%s)-$RANDOM@fiapx.local"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

passo() { echo "==> $*"; }
falha() { echo "FALHOU: $*" >&2; exit 1; }

passo "cadastro e login ($EMAIL)"
CRED="{\"email\":\"$EMAIL\",\"senha\":\"senha-do-smoke\"}"
curl -fsS -X POST "$API/usuarios" -H 'Content-Type: application/json' -d "$CRED"
TOKEN=$(curl -fsS -X POST "$API/login" -H 'Content-Type: application/json' -d "$CRED" | sed -E 's/.*"token":"([^"]+)".*/\1/')
[ -n "$TOKEN" ] || falha "login sem token"
AUTH="Authorization: Bearer $TOKEN"

passo "rota protegida sem token devolve 401"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$API/videos")" = 401 ] || falha "GET /videos sem token deveria ser 401"

passo "upload de 2 vídeos válidos + 1 inválido"
printf 'isto nao e um video' > "$TMP/quebrado.mp4"
curl -fsS -H "$AUTH" -F "video=@$AMOSTRA;filename=a.mp4" -F "video=@$AMOSTRA;filename=b.mp4" -F "video=@$TMP/quebrado.mp4" "$API/videos" >/dev/null

passo "aguardando processamento"
for _ in $(seq 60); do
  LISTA=$(curl -fsS -H "$AUTH" "$API/videos")
  echo "$LISTA" | grep -qE '"status":"(PENDENTE|PROCESSANDO)"' || break
  sleep 1
done
CONCLUIDOS=$(echo "$LISTA" | grep -o '"status":"CONCLUIDO"' | wc -l)
ERROS=$(echo "$LISTA" | grep -o '"status":"ERRO"' | wc -l)
[ "$CONCLUIDOS" -eq 2 ] && [ "$ERROS" -eq 1 ] || falha "esperado 2 CONCLUIDO e 1 ERRO: $LISTA"

passo "download do zip"
URL=$(echo "$LISTA" | grep -o '"download_url":"[^"]*"' | head -1 | cut -d'"' -f4)
curl -fsS -H "$AUTH" -o "$TMP/frames.zip" "$API$URL"
[ "$(head -c 2 "$TMP/frames.zip")" = "PK" ] || falha "download não é um zip"

passo "e-mail de erro no Mailpit"
for _ in $(seq 10); do
  curl -fsS "$MAILPIT/api/v1/search?query=to:$EMAIL" | grep -q 'quebrado.mp4' && { echo "OK: tudo certo"; exit 0; }
  sleep 1
done
falha "e-mail de erro não chegou para $EMAIL"
