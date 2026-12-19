// Worker: consome a fila de vídeos, extrai os frames com ffmpeg e publica o resultado.
// Escala de duas formas: WORKER_CONCURRENCIA goroutines por processo e N réplicas do container.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"fiapx/internal/queue"
	"fiapx/internal/worker"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("worker encerrado com erro", "erro", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	concorrencia, err := strconv.Atoi(env("WORKER_CONCURRENCIA", "2"))
	if err != nil || concorrencia < 1 {
		return errors.New("WORKER_CONCURRENCIA inválida")
	}
	dataDir := env("DATA_DIR", "./data")

	fila, err := queue.Dial(env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"))
	if err != nil {
		return err
	}
	defer fila.Close()

	// prefetch = concorrência: cada goroutine segura no máximo uma mensagem;
	// o excedente fica esperando no RabbitMQ, que é o que absorve os picos.
	entregas, err := fila.Consume(queue.FilaProcessar, concorrencia)
	if err != nil {
		return err
	}

	go func() {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.Handler())
		mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		slog.Error("servidor de métricas parou", "erro", http.ListenAndServe(":"+env("METRICS_PORT", "9100"), mux))
	}()

	caiu := make(chan struct{})
	var fechar sync.Once
	for range concorrencia {
		go func() {
			for d := range entregas {
				var m queue.ProcessarVideo
				if err := json.Unmarshal(d.Body, &m); err != nil {
					slog.Error("mensagem inválida, descartada", "erro", err)
					d.Nack(false, false)
					continue
				}
				// Ack só depois do resultado publicado: se o worker morrer no meio,
				// o RabbitMQ reentrega a mensagem para outro worker.
				if err := worker.Processar(ctx, fila, dataDir, m); err != nil {
					slog.Error("devolvendo vídeo para a fila", "video_id", m.VideoID, "erro", err)
					d.Nack(false, true)
					continue
				}
				d.Ack(false)
			}
			fechar.Do(func() { close(caiu) }) // canal de entregas fechou: conexão perdida
		}()
	}

	slog.Info("worker no ar", "concorrencia", concorrencia)
	select {
	case <-ctx.Done():
		// Mensagens em andamento ficam sem ack e voltam para a fila quando a conexão fecha.
		return nil
	case <-caiu:
		return errors.New("conexão com o RabbitMQ caiu")
	}
}

func env(chave, padrao string) string {
	if v := os.Getenv(chave); v != "" {
		return v
	}
	return padrao
}
