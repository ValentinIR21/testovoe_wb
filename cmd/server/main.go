package main

import (
	"context"
	"log"
	"net/http"
	"orders/internal/broker"
	"orders/internal/cache"
	"orders/internal/handler"
	"orders/internal/repository"
	"orders/internal/service"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Подключение к PostgreSQL
	postgresURL := getEnv("DB_URL", "postgres://postgres:pass@postgres:5432/orders")

	repo, err := repository.NewPostgresRepository(ctx, postgresURL)
	if err != nil {
		log.Fatalf("(main) не удалось подклюиться к PostgreSQL: %v", err)
	}
	defer repo.Close()

	log.Println("(main) PostgreSQL подключен")

	//Cache
	orderCache := cache.NewOrderCache(cache.DefaultTTL, 10*time.Minute)

	orders, err := repo.FindAll(ctx)
	if err != nil {
		log.Fatalf("Не удалось восстановить кэш из БД: %v", err)
	}

	orderCache.LoadData(orders)

	log.Printf("(main) Кэш создан (tll = %v, cleanup 10 min)", cache.DefaultTTL)

	// Service
	orderService := service.NewOrderService(repo, orderCache)

	//Kafka
	kafkaAddr := getEnv("KAFKA_ADDR", "localhost:9092")

	kafkaBroker, err := broker.NewKafkaBroker([]string{kafkaAddr}, orderService)
	if err != nil {
		log.Fatalf("Не удалось подключиться к kafka: %v", err)
	}
	defer kafkaBroker.Close()

	log.Println("(main) kafka подключена")

	if err := kafkaBroker.StartConsumer("new_orders"); err != nil {
		log.Fatalf("(main) не удалось запустить kafka-consumer: %v", err)
	}

	// handler
	h := handler.NewOrderHandler(orderService, kafkaBroker)
	h.Routes()

	// http server
	addr := getEnv("HTTP_ADDR", ":8081")

	server := http.Server{
		Addr:    addr,
		Handler: nil,
	}

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("(main) ошибка запуска сервера: %v", err)
		}
	}()

	// Ожидания сигнала завершения
	<-ctx.Done()
	log.Println("Получен сигнал завершения")

	stop()

	shutdowmCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdowmCtx); err != nil {
		log.Fatalf("Ошибка при остановке сервера")
	}

	log.Println("Сервер остановлен")
}

// Чтение перем окружение
func getEnv(valVariable, valDefualt string) string {

	if val := os.Getenv(valVariable); val != "" {
		return val
	}

	return valDefualt
}
