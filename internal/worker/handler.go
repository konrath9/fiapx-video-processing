package worker

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"fiapx/internal/queue"
)

var (
	processados = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "videos_processados_total",
		Help: "Vídeos processados pelo worker, por status final.",
	}, []string{"status"})
	duracao = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "video_processamento_segundos",
		Help:    "Tempo para extrair os frames e gerar o zip.",
		Buckets: prometheus.ExponentialBuckets(0.5, 2, 10),
	})
)

type Publisher interface {
	Publish(ctx context.Context, fila string, v any) error
}

// Processar executa um vídeo e publica o resultado.
// Só devolve erro quando não conseguiu publicar: aí a mensagem volta para a fila.
// Falha do vídeo em si (arquivo inválido etc.) vira status ERRO, não erro aqui.
func Processar(ctx context.Context, pub Publisher, dataDir string, m queue.ProcessarVideo) error {
	if err := pub.Publish(ctx, queue.FilaResultado, queue.ResultadoVideo{VideoID: m.VideoID, Status: queue.Processando}); err != nil {
		return err
	}

	video := filepath.Join(dataDir, m.Caminho)
	zipRel := filepath.Join("outputs", m.VideoID+".zip")
	inicio := time.Now()
	frames, err := ExtrairFrames(ctx, video, filepath.Join(dataDir, zipRel))
	if ctx.Err() != nil {
		// Desligando no meio do ffmpeg: não marca ERRO, a mensagem volta para a fila sem ack.
		return ctx.Err()
	}
	duracao.Observe(time.Since(inicio).Seconds())

	r := queue.ResultadoVideo{VideoID: m.VideoID, Status: queue.Concluido, ZipPath: filepath.ToSlash(zipRel), Frames: frames}
	if err != nil {
		r = queue.ResultadoVideo{VideoID: m.VideoID, Status: queue.Erro, Erro: err.Error()}
		slog.Error("falha ao processar vídeo", "video_id", m.VideoID, "erro", err)
	}
	if err := pub.Publish(ctx, queue.FilaResultado, r); err != nil {
		return err
	}
	processados.WithLabelValues(string(r.Status)).Inc()
	if r.Status == queue.Concluido {
		os.Remove(video)
	}
	slog.Info("vídeo processado", "video_id", m.VideoID, "status", r.Status, "frames", frames)
	return nil
}
