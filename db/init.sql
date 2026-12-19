-- Script de criação do banco da FIAP X.
-- Executado automaticamente pelo container do Postgres na primeira subida
-- (montado em /docker-entrypoint-initdb.d). Idempotente: pode rodar de novo.

CREATE TABLE IF NOT EXISTS usuarios (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email       TEXT NOT NULL UNIQUE,
    senha_hash  TEXT NOT NULL,              -- bcrypt
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS videos (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    usuario_id     UUID NOT NULL REFERENCES usuarios (id) ON DELETE CASCADE,
    nome_arquivo   TEXT NOT NULL,           -- nome original, só para exibição
    status         TEXT NOT NULL DEFAULT 'PENDENTE'
                   CHECK (status IN ('PENDENTE', 'PROCESSANDO', 'CONCLUIDO', 'ERRO')),
    zip_path       TEXT,                    -- relativo ao volume compartilhado
    frames         INT,
    erro           TEXT,
    publicado_em   TIMESTAMPTZ,             -- quando o RabbitMQ confirmou a mensagem; nulo = ainda na outbox
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Atende a listagem "meus vídeos, mais recentes primeiro".
CREATE INDEX IF NOT EXISTS ix_videos_usuario_criado ON videos (usuario_id, criado_em DESC);

-- Atende a outbox: vídeos aceitos que ainda não chegaram à fila (normalmente zero linhas).
CREATE INDEX IF NOT EXISTS ix_videos_nao_publicados ON videos (criado_em) WHERE publicado_em IS NULL;
