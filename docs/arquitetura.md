# Arquitetura — FIAP X Processamento de Vídeos

## 1. Problema

O projeto base da FIAP X (`main.go`, Go + Gin) recebia um vídeo, rodava o `ffmpeg` **dentro da própria requisição HTTP**
e devolvia um zip com os frames. Os problemas desse desenho, que guiaram as decisões abaixo:

| No projeto base | Consequência | O que mudou |
|---|---|---|
| Processamento síncrono no handler HTTP | Vídeo longo derruba a requisição por timeout; 10 uploads simultâneos = 10 ffmpeg na mesma máquina | Upload só salva e enfileira (`202 Accepted`). O processamento vai para **workers** que consomem uma **fila** |
| Nada persistido além de arquivos soltos | Reiniciou, perdeu o estado; não há status | **PostgreSQL** guarda usuários e o status de cada vídeo |
| Sem autenticação; `/api/status` lista o zip de todo mundo | Qualquer pessoa baixa o vídeo de qualquer outra | **Usuário e senha** (bcrypt) + **JWT**; cada consulta filtra pelo dono |
| `/download/:filename` usa o nome vindo da URL | Path traversal | No disco, os arquivos levam o **UUID** do vídeo, nunca o nome enviado |
| Erro só aparece na tela de quem estava esperando | Usuário que fechou a aba nunca fica sabendo | **E-mail** automático quando o processamento falha |
| Um processo único | Não escala | API e worker são **serviços separados**; o worker escala horizontalmente |
| Dockerfile roda `go run` como root | Imagem grande, compila no start, superfície de ataque | Build multi-stage, binário estático, usuário sem privilégio |

## 2. Visão geral

```mermaid
flowchart LR
    U["Usuário<br/>(navegador ou curl)"] -->|"HTTP + JWT"| API

    subgraph Aplicação
        API["video-api (Go)<br/>login, upload, status, download<br/>consumidor de resultados"]
        W1["video-worker 1<br/>(ffmpeg)"]
        W2["video-worker N<br/>(ffmpeg)"]
    end

    API -->|"ProcessarVideo"| Q1[["RabbitMQ<br/>videos.processar"]]
    Q1 --> W1 & W2
    W1 & W2 -->|"ResultadoVideo<br/>PROCESSANDO / CONCLUIDO / ERRO"| Q2[["RabbitMQ<br/>videos.resultado"]]
    Q2 --> API

    API --- PG[("PostgreSQL<br/>usuarios, videos")]
    API --- VOL[("Volume compartilhado<br/>uploads/ e outputs/")]
    W1 & W2 --- VOL
    API -->|"SMTP"| MAIL["Mailpit<br/>(SMTP local)"]

    PROM["Prometheus"] -.->|"/metrics"| API & W1 & W2 & Q1
    GRAF["Grafana"] --> PROM
```

### Componentes

| Componente | Responsabilidade | Por que assim |
|---|---|---|
| **video-api** | Cadastro e login, recebe os uploads, lista o status, entrega o zip. Consome `videos.resultado` para atualizar o status e enviar o e-mail de erro | É o **único dono do banco**: o worker não tem credencial do Postgres (banco por serviço, como na Fase 4) |
| **video-worker** | Consome `videos.processar`, roda o `ffmpeg` (1 frame por segundo), gera o zip e publica o resultado | Sem estado e sem banco. Escala só aumentando réplicas. É o único container com ffmpeg instalado |
| **RabbitMQ** | Buffer entre quem recebe e quem processa | Absorve picos. Já usado na Fase 4 (MassTransit); aqui com o cliente oficial `amqp091-go` |
| **PostgreSQL** | Usuários e status dos vídeos | Dado relacional simples (usuário 1→N vídeos), com transação e constraint de status |
| **Volume `dados`** | Vídeos enviados (`uploads/`) e zips gerados (`outputs/`) | Mais simples para rodar com Compose. Em nuvem vira S3 (ver seção 7) |
| **Mailpit** | Servidor SMTP de desenvolvimento com caixa de entrada web | Mostra o e-mail no vídeo de demonstração sem conta externa. Em produção, troca-se pelo SMTP do SES/SendGrid |
| **Prometheus + Grafana** | Métricas e dashboard | Stack recomendada no enunciado. Dashboard provisionado automaticamente |

## 3. Fluxo principal

```mermaid
sequenceDiagram
    autonumber
    actor U as Usuário
    participant API as video-api
    participant DB as PostgreSQL
    participant FS as Volume
    participant MQ as RabbitMQ
    participant W as video-worker
    participant M as SMTP

    U->>API: POST /login (e-mail, senha)
    API->>DB: busca usuário, compara bcrypt
    API-->>U: 200 { token JWT }

    U->>API: POST /videos (multipart, 1..N arquivos)
    loop para cada arquivo
        API->>DB: INSERT video (PENDENTE) → id
        API->>FS: salva uploads/{id}.mp4
        API->>MQ: publica ProcessarVideo (persistente, espera confirm)
    end
    API-->>U: 202 Accepted [ {id, PENDENTE}, ... ]

    MQ->>W: entrega (prefetch = concorrência)
    W->>MQ: ResultadoVideo PROCESSANDO
    W->>FS: ffmpeg -vf fps=1 → frames → outputs/{id}.zip
    alt sucesso
        W->>MQ: ResultadoVideo CONCLUIDO (frames, zip)
    else vídeo inválido
        W->>MQ: ResultadoVideo ERRO (motivo)
    end
    W->>MQ: ack (só depois do resultado publicado)

    MQ->>API: ResultadoVideo
    API->>DB: UPDATE status (nunca sai de CONCLUIDO/ERRO)
    opt status ERRO
        API->>M: e-mail "Falha ao processar o vídeo X"
    end
    API->>MQ: ack

    U->>API: GET /videos (polling)
    API-->>U: lista com status e download_url
    U->>API: GET /videos/{id}/download
    API-->>U: zip
```

### Estados do vídeo

```mermaid
stateDiagram-v2
    [*] --> PENDENTE: upload aceito
    PENDENTE --> PROCESSANDO: worker pegou
    PENDENTE --> ERRO: falha ao salvar/enfileirar
    PROCESSANDO --> CONCLUIDO: zip gerado
    PROCESSANDO --> ERRO: ffmpeg falhou → e-mail
    CONCLUIDO --> [*]
    ERRO --> [*]
```

## 4. Como cada requisito é atendido

| Requisito do enunciado | Como |
|---|---|
| Processar mais de um vídeo ao mesmo tempo | Cada worker roda `WORKER_CONCURRENCIA` goroutines, e o Compose sobe N réplicas (`--scale worker=N`). O upload aceita vários arquivos na mesma requisição |
| Não perder requisição em pico | Ver seção 5 |
| Protegido por usuário e senha | `POST /usuarios` e `POST /login`. Senha com **bcrypt**, token **JWT HS256** com expiração de 1h, algoritmo fixado na validação (bloqueia `alg: none`) |
| Listagem de status por usuário | `GET /videos`. A consulta sempre filtra por `usuario_id` do token |
| Notificação de erro | Consumer de resultados envia e-mail ao dono quando o status vira `ERRO` |
| Persistir os dados | PostgreSQL (metadados) + volume (arquivos) |
| Arquitetura escalável | API e worker sem estado em memória, comunicação por fila, workers escalam horizontalmente |
| Versionado no GitHub, testes, CI/CD | GitHub Actions: lint, testes unitários e de integração com cobertura mínima de 80%, teste ponta a ponta com Compose, publicação das imagens no GHCR |

## 5. Garantia de entrega (não perder requisição)

A fila é o que separa a **velocidade de chegada** da **velocidade de processamento**. Num pico, os vídeos esperam no
RabbitMQ em vez de derrubar a API. Cada elo da corrente foi pensado para não perder mensagem:

1. **API → fila:** a fila é `durable` e a mensagem é `persistent` (sobrevivem a restart do broker). A API usa
   **publisher confirms** e só marca o vídeo como publicado (`publicado_em`) depois que o RabbitMQ confirmou que gravou.
2. **Outbox:** a API só responde `202` depois de gravar o vídeo no banco e o arquivo no volume. Se o publish falhar
   (fila fora, ou a API caiu entre o `INSERT` e o publish), o vídeo continua com `publicado_em` nulo. A cada 30 s a
   API republica esses vídeos (os com mais de 2 min, para não pegar um upload ainda sendo gravado). Se o arquivo não
   existe, o upload foi interrompido e o vídeo vira `ERRO`. A tabela `videos` é a própria outbox: não precisa de
   tabela extra porque a mensagem é só o id e o caminho do arquivo. **Testado:** um vídeo inserido sem publicar foi
   republicado e concluído no ciclo seguinte.
3. **Fila → worker:** `ack` manual, enviado só **depois** de publicar o resultado. Se o worker morrer no meio do
   ffmpeg, o RabbitMQ devolve a mensagem para outro worker. **Testado:** com 2 workers, matamos (`docker kill`) o
   que estava processando um vídeo de 15 min, e o outro assumiu e concluiu (900 frames).
4. **`prefetch = concorrência`:** cada worker segura só as mensagens que consegue processar. O resto fica na fila,
   disponível para réplicas novas.
5. **Idempotência:** como a entrega é *at-least-once* (e a outbox pode republicar), uma mensagem pode chegar duas
   vezes. O `UPDATE` só altera vídeos que ainda não estão em `CONCLUIDO`/`ERRO`, então uma reentrega atrasada não
   regride o status nem manda e-mail repetido.
6. **Desligamento:** se o worker recebe SIGTERM no meio de um vídeo, ele **não** marca ERRO. A mensagem fica sem ack
   e volta para a fila.

**Teste de pico:** 30 uploads simultâneos com 4 workers. Os 30 foram aceitos (`202`) e os 30 concluídos.

## 6. Segurança

- Senhas com bcrypt (custo padrão), de 8 a 72 caracteres (72 é o limite do bcrypt).
- Login devolve a mesma mensagem para e-mail inexistente e senha errada (não revela quais e-mails existem).
- JWT assinado com segredo vindo de variável de ambiente. A API não sobe com segredo menor que 16 caracteres.
- Todo acesso a vídeo filtra por dono. O vídeo de outro usuário devolve `404`, não `403`, para não revelar que existe.
- Nome de arquivo enviado pelo usuário nunca vira caminho no disco. Os nomes no disco são UUIDs.
- Assunto do e-mail codificado (RFC 2047), o que impede injeção de cabeçalho via nome do arquivo.
- Tamanho máximo de upload configurável (`MAX_UPLOAD_MB`, padrão 500).
- Containers rodam com usuário sem privilégio (uid 10001).

## 7. Escalabilidade e caminho para produção

| Hoje (Compose) | Em nuvem |
|---|---|
| `docker compose up --scale worker=N` | Deployment do worker no Kubernetes com **KEDA** escalando pelo tamanho da fila `videos.processar` (HPA por CPU também funciona, já que o ffmpeg é CPU-bound) |
| Volume Docker compartilhado | **S3**: a API grava o upload no bucket, o worker baixa, processa e sobe o zip, e o download vira URL pré-assinada. É a única troca necessária para workers em máquinas diferentes |
| RabbitMQ em container | Amazon MQ (RabbitMQ) ou SQS |
| Postgres em container | RDS (como nas Fases 3 e 4) |
| Mailpit | SES |

A troca do volume por S3 é isolada: só `salvar` (API), `ExtrairFrames` (worker) e `baixarZip` (API) tocam em arquivo.

## 8. Observabilidade

Métricas expostas em `/metrics` (formato Prometheus):

| Métrica | Origem | Para quê |
|---|---|---|
| `http_requisicao_segundos{rota,status}` | API | Latência e erros por rota |
| `videos_enviados_total` | API | Volume de entrada |
| `videos_processados_total{status}` | Worker | Vazão e taxa de erro |
| `video_processamento_segundos` | Worker | Tempo de ffmpeg + zip (p50/p95) |
| `rabbitmq_queue_messages_ready/unacked` | RabbitMQ | Tamanho da fila: se cresce, faltam workers |

O dashboard **FIAP X** do Grafana é provisionado automaticamente. Logs em JSON (`log/slog`) com `video_id` em todas as
linhas do processamento.

## 9. Modelo de dados

Script: [`db/init.sql`](../db/init.sql). Roda sozinho na primeira subida do Postgres.

```mermaid
erDiagram
    usuarios ||--o{ videos : envia
    usuarios {
        uuid id PK
        text email UK
        text senha_hash
        timestamptz criado_em
    }
    videos {
        uuid id PK
        uuid usuario_id FK
        text nome_arquivo
        text status "PENDENTE | PROCESSANDO | CONCLUIDO | ERRO"
        text zip_path
        int frames
        text erro
        timestamptz publicado_em "nulo = ainda na outbox"
        timestamptz criado_em
        timestamptz atualizado_em
    }
```

Índice `(usuario_id, criado_em DESC)` atende a listagem "meus vídeos, mais recentes primeiro". O índice parcial
`(criado_em) WHERE publicado_em IS NULL` atende a outbox e fica praticamente vazio, já que quase todo vídeo é
publicado na hora.

## 10. Decisões

| Decisão | Alternativa considerada | Motivo |
|---|---|---|
| Go | .NET (stack das Fases 1–4) | O projeto base é Go, e o binário estático gera imagens pequenas. Goroutines encaixam naturalmente no worker concorrente |
| `net/http` da biblioteca padrão | Gin (usado no projeto base) | Desde o Go 1.22 o `ServeMux` tem rota por método e parâmetro (`GET /videos/{id}/download`). Uma dependência a menos |
| Dois serviços (API + worker) | Serviço separado de notificação ou de autenticação | O ponto de escala é o ffmpeg. Separar e-mail e login só aumentaria deploys sem ganho real |
| RabbitMQ | Kafka | O padrão é fila de trabalho com ack por mensagem e redistribuição entre consumidores, que é exatamente o modelo do RabbitMQ. Kafka brilha em log de eventos/replay, que não é o caso |
| Worker publica o resultado na fila em vez de gravar no banco | Worker com acesso ao Postgres | Mantém um único dono do banco (lição da Fase 4) e o worker sem credenciais |
| PostgreSQL sem Redis | Redis como cache (sugerido no enunciado) | Não há leitura pesada para cachear. A listagem é uma consulta indexada por usuário, e o estado que precisa sobreviver a falhas (vídeos, fila) já está no Postgres e no RabbitMQ. Redis entraria se a listagem virasse gargalo |
| Polling do status | WebSocket/SSE | Mais simples. A página consulta a cada 3 s |
| Mailpit | SES/SendGrid | Roda local, sem conta. A troca é só de endereço SMTP + autenticação |
