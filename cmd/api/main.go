// API: cadastro/login, upload de vídeos, listagem de status e download do zip.
// Também consome a fila de resultados para atualizar o status e notificar erros.
package main

import (
	"context"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"net/smtp"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"fiapx/internal/api"
	"fiapx/internal/queue"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("api encerrada com erro", "erro", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	segredo := os.Getenv("JWT_SECRET")
	if len(segredo) < 16 {
		return errors.New("JWT_SECRET precisa ter pelo menos 16 caracteres")
	}

	db, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://fiapx:fiapx@localhost:5432/fiapx"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Ping(ctx); err != nil {
		return err
	}

	fila, err := queue.Dial(env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"))
	if err != nil {
		return err
	}
	defer fila.Close()

	store := &api.PgStore{DB: db}
	entregas, err := fila.Consume(queue.FilaResultado, 10)
	if err != nil {
		return err
	}
	go func() {
		api.ConsumirResultados(ctx, entregas, store, enviarEmail(env("SMTP_ADDR", "localhost:1025"), env("SMTP_FROM", "nao-responda@fiapx.local")))
		if ctx.Err() == nil {
			// ponytail: sem reconexão; o processo cai e o Docker/K8s reinicia (restart: unless-stopped).
			slog.Error("conexão com o RabbitMQ caiu")
			os.Exit(1)
		}
	}()

	maxMB, _ := strconv.ParseInt(env("MAX_UPLOAD_MB", "500"), 10, 64)
	app := &api.Server{
		Store:         store,
		Fila:          fila,
		Auth:          api.Auth{Segredo: []byte(segredo), Validade: time.Hour},
		DataDir:       env("DATA_DIR", "./data"),
		MaxUploadByte: maxMB << 20,
	}
	go func() {
		tique := time.NewTicker(30 * time.Second)
		defer tique.Stop()
		for {
			app.RepublicarPendentes(ctx, 2*time.Minute)
			select {
			case <-ctx.Done():
				return
			case <-tique.C:
			}
		}
	}()

	srv := &http.Server{
		Addr:              ":" + env("PORT", "8080"),
		Handler:           app.Routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		desligar, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		srv.Shutdown(desligar)
	}()

	slog.Info("api no ar", "addr", srv.Addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func enviarEmail(addr, de string) api.Notificar {
	return func(para, assunto, corpo string) error {
		// Q-encoding também neutraliza \r\n no assunto (o nome do arquivo vem do usuário).
		msg := "From: " + de + "\r\nTo: " + para +
			"\r\nSubject: " + mime.QEncoding.Encode("utf-8", assunto) +
			"\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n" + corpo
		// ponytail: SMTP sem autenticação (Mailpit). Para SES/SendGrid, passar smtp.PlainAuth com usuário e senha de env.
		return smtp.SendMail(addr, nil, de, []string{para}, []byte(msg))
	}
}

func env(chave, padrao string) string {
	if v := os.Getenv(chave); v != "" {
		return v
	}
	return padrao
}
