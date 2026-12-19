package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"fiapx/internal/queue"
)

type Notificar func(para, assunto, corpo string) error

// TratarResultado grava o status vindo do worker e, se deu erro, avisa o dono por e-mail.
func TratarResultado(ctx context.Context, store Store, notificar Notificar, r queue.ResultadoVideo) error {
	email, nome, err := store.AtualizarVideo(ctx, r)
	if errors.Is(err, ErrNaoEncontrado) {
		return nil // vídeo já finalizado: mensagem repetida, só descarta
	}
	if err != nil {
		return err
	}
	if r.Status == queue.Erro {
		corpo := fmt.Sprintf("Não conseguimos processar o vídeo %q.\n\nMotivo: %s\n\nEnvie o arquivo novamente ou tente outro formato.", nome, r.Erro)
		// ponytail: falha no e-mail só é logada (o status já está salvo); fila de retry de e-mail se virar requisito.
		if err := notificar(email, "Falha ao processar o vídeo "+nome, corpo); err != nil {
			slog.Error("falha ao enviar e-mail", "video_id", r.VideoID, "erro", err)
		}
	}
	return nil
}

// ConsumirResultados roda até o canal de entregas fechar (conexão com o RabbitMQ caiu).
func ConsumirResultados(ctx context.Context, entregas <-chan amqp.Delivery, store Store, notificar Notificar) {
	for d := range entregas {
		var r queue.ResultadoVideo
		if err := json.Unmarshal(d.Body, &r); err != nil {
			slog.Error("mensagem de resultado inválida, descartada", "erro", err)
			d.Nack(false, false)
			continue
		}
		if err := TratarResultado(ctx, store, notificar, r); err != nil {
			slog.Error("falha ao gravar resultado, devolvendo para a fila", "video_id", r.VideoID, "erro", err)
			time.Sleep(time.Second) // evita loop quente enquanto o banco está fora
			d.Nack(false, true)
			continue
		}
		d.Ack(false)
	}
}
