# FIAP X — Processamento de Vídeos

[![CI/CD](https://github.com/konrath9/fiapx-video-processing/actions/workflows/ci.yml/badge.svg)](https://github.com/konrath9/fiapx-video-processing/actions/workflows/ci.yml)

Hackathon da Fase 5 da Pós Tech SOAT. O usuário envia um ou mais vídeos e baixa um `.zip` com os frames (1 por
segundo). É a reescrita do projeto base da FIAP X, que processava tudo dentro da requisição HTTP, para uma arquitetura
com **fila, workers escaláveis, autenticação, persistência, notificação de erro, testes, CI/CD e monitoramento**.

**Documentação da arquitetura:** [docs/arquitetura.md](docs/arquitetura.md), com diagramas, fluxo, garantias de entrega e decisões.

```mermaid
flowchart LR
    U[Usuário] -->|HTTP + JWT| API[video-api]
    API -->|ProcessarVideo| Q1[[videos.processar]]
    Q1 --> W[video-worker x N<br/>ffmpeg]
    W -->|ResultadoVideo| Q2[[videos.resultado]]
    Q2 --> API
    API --- PG[(PostgreSQL)]
    API --- V[(volume<br/>uploads/outputs)]
    W --- V
    API -->|erro| MAIL[e-mail]
```

## Tecnologias

| | |
|---|---|
| Linguagem | Go 1.26+ (`net/http`, `log/slog`, goroutines) |
| Mensageria | RabbitMQ 4 (`amqp091-go`), com fila durável, publisher confirms e ack manual |
| Banco | PostgreSQL 17 (`pgx`) |
| Processamento | ffmpeg |
| Autenticação | bcrypt + JWT (`golang-jwt`) |
| Notificação | SMTP (Mailpit no ambiente local) |
| Monitoramento | Prometheus + Grafana (dashboard provisionado) |
| Containers | Docker (multi-stage, usuário sem privilégio) + Docker Compose |
| CI/CD | GitHub Actions, com imagens publicadas no GHCR |

## Como rodar

Pré-requisito: Docker com Compose.

```bash
docker compose up -d --build
```

| Serviço | URL |
|---|---|
| **Aplicação** (página web + API) | http://localhost:8080 |
| E-mails enviados (Mailpit) | http://localhost:8025 |
| Grafana, dashboard "FIAP X" | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| RabbitMQ (fiapx / fiapx) | http://localhost:15672 |

Mais workers processando em paralelo:

```bash
docker compose up -d --scale worker=5
```

Teste ponta a ponta (cadastro, login, upload de 3 vídeos, processamento, download e e-mail de erro):

```bash
bash scripts/smoke.sh
```

## API

Todas as rotas de vídeo exigem `Authorization: Bearer <token>`.

| Método | Rota | Descrição |
|---|---|---|
| `POST` | `/usuarios` | Cadastro `{"email","senha"}`. Senha de 8 a 72 caracteres |
| `POST` | `/login` | Devolve `{"token"}` (JWT válido por 1h) |
| `POST` | `/videos` | Upload multipart, campo `video` (aceita vários). Responde `202` com os vídeos na fila |
| `GET` | `/videos` | Lista os vídeos do usuário com status e `download_url` |
| `GET` | `/videos/{id}/download` | Baixa o zip (`409` se ainda não terminou) |
| `GET` | `/health` | Healthcheck |
| `GET` | `/metrics` | Métricas Prometheus |

Exemplo com curl:

```bash
curl -X POST localhost:8080/usuarios -H 'Content-Type: application/json' -d '{"email":"eu@exemplo.com","senha":"minha-senha"}'
TOKEN=$(curl -s -X POST localhost:8080/login -H 'Content-Type: application/json' -d '{"email":"eu@exemplo.com","senha":"minha-senha"}' | sed -E 's/.*"token":"([^"]+)".*/\1/')
curl -H "Authorization: Bearer $TOKEN" -F video=@meu-video.mp4 -F video=@outro.mov localhost:8080/videos
curl -H "Authorization: Bearer $TOKEN" localhost:8080/videos
curl -H "Authorization: Bearer $TOKEN" -o frames.zip localhost:8080/videos/<id>/download
```

Status possíveis: `PENDENTE` → `PROCESSANDO` → `CONCLUIDO` ou `ERRO`. No erro, o usuário recebe um e-mail com o motivo.

## Configuração

| Variável | Serviço | Padrão |
|---|---|---|
| `DATABASE_URL` | api | `postgres://fiapx:fiapx@localhost:5432/fiapx` |
| `RABBITMQ_URL` | api, worker | `amqp://guest:guest@localhost:5672/` |
| `JWT_SECRET` | api | obrigatória, mínimo 16 caracteres |
| `DATA_DIR` | api, worker | `./data` (`/data` nas imagens) |
| `MAX_UPLOAD_MB` | api | `500` |
| `SMTP_ADDR` / `SMTP_FROM` | api | `localhost:1025` / `nao-responda@fiapx.local` |
| `WORKER_CONCURRENCIA` | worker | `2` (vídeos simultâneos por réplica) |

## Banco de dados

Script de criação: [`db/init.sql`](db/init.sql). O container do Postgres roda o script na primeira subida.

## Estrutura

```
cmd/api, cmd/worker      executáveis (configuração e ligação das peças)
internal/api             handlers HTTP, autenticação, acesso ao banco, consumidor de resultados
internal/worker          ffmpeg + zip e o tratamento de cada mensagem
internal/queue           contrato das mensagens e cliente RabbitMQ
db/init.sql              script do banco
monitoring/              Prometheus e Grafana (datasource + dashboard)
scripts/smoke.sh         teste ponta a ponta
testdata/amostra.mp4     vídeo de 3 s usado nos testes
```

## Testes

```bash
go test ./...                                   # unitários (precisa de ffmpeg no PATH para os do worker)
TEST_DATABASE_URL=postgres://fiapx:fiapx@localhost:5432/fiapx_test \
TEST_RABBITMQ_URL=amqp://fiapx:fiapx@localhost:5672/ \
go test -coverpkg=./internal/... -coverprofile=coverage.out ./...   # + integração com Postgres e RabbitMQ reais
```

Os testes de integração são pulados quando as variáveis não estão definidas. No CI elas estão, com Postgres e RabbitMQ
como service containers. A cobertura total é de **82%** (o CI falha abaixo de 80%).

Sem Go instalado, dá para rodar tudo num container:

```bash
docker run --rm -v "$PWD":/src -w /src golang:1-alpine sh -c "apk add -q ffmpeg && go test ./..."
```

## CI/CD

[`.github/workflows/ci.yml`](.github/workflows/ci.yml), em todo push e PR:

1. **Testes:** `gofmt`, `go vet`, testes unitários e de integração com `-race`, cobertura mínima de 80%.
2. **Ponta a ponta:** sobe o `docker compose` completo e roda `scripts/smoke.sh`.
3. **Publicação** (só na `main`): imagens `api` e `worker` no GitHub Container Registry, com tags `latest` e SHA do commit.
