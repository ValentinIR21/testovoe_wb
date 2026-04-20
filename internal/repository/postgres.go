package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"orders/internal/domain"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresRepository struct {
	pool *pgxpool.Pool
}

func NewPostgresRepository(ctx context.Context, connString string) (*PostgresRepository, error) {

	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("Не удалось создать пул соединений: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("БД не пингуется: %w", err)
	}

	return &PostgresRepository{pool: pool}, nil
}

func (r *PostgresRepository) Close() {
	r.pool.Close()
}

// Вставляет заказ в таблицу orders.
// ON CONFLICT DO NOTHING — защита от дублей: если заказ с таким order_uid уже есть, операция просто игнорируется без ошибки.
func (r *PostgresRepository) Save(ctx context.Context, order domain.Order) error {

	deliveryJSON, err := json.Marshal(order.Delivery)
	if err != nil {
		return fmt.Errorf("Ошибка сериализации delivery: %w", err)
	}

	paymentJSON, err := json.Marshal(order.Payment)
	if err != nil {
		return fmt.Errorf("Ошибка сериализации payment: %w", err)
	}

	itemsJSON, err := json.Marshal(order.Items)
	if err != nil {
		return fmt.Errorf("Ошибка сериализации items: %w", err)
	}

	const query = `
		INSERT INTO orders (
			order_uid, track_number, entry, delivery, payment, items,
			locale, internal_signature, customer_id, delivery_service,
			shardkey, sm_id, date_created, oof_shard ) 
		VALUES ( $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14 )
		ON CONFLICT (order_uid) DO NOTHING
	`

	_, err = r.pool.Exec(ctx, query,
		order.OrderUID,
		order.TrackNumber,
		order.Entry,
		deliveryJSON,
		paymentJSON,
		itemsJSON,
		order.Locale,
		order.InternalSignature,
		order.CustomerID,
		order.DeliveryService,
		order.Shardkey,
		order.SmID,
		order.DateCreated,
		order.OofShard,
	)
	if err != nil {
		return fmt.Errorf("Ошибка вставки товара %s, %w", order.OrderUID, err)
	}

	return nil
}

// Ищет заказ по order_uid. Вложенные JSONB-поля десериализуются обратно в Go-структуры.
func (r *PostgresRepository) FindByUID(ctx context.Context, uid string) (domain.Order, error) {

	const query = `
		SELECT 
			order_uid, track_number, entry, delivery, payment, items,
			locale, internal_signature, customer_id, delivery_service,
			shardkey, sm_id, date_created, oof_shard
		FROM orders
		WHERE order_uid = $1
	`

	var order domain.Order
	var deliveryJSON, paymentJSON, itemsJSON []byte

	err := r.pool.QueryRow(ctx, query, uid).Scan(
		&order.OrderUID, &order.TrackNumber, &order.Entry,
		&deliveryJSON, &paymentJSON, &itemsJSON,
		&order.Locale, &order.InternalSignature, &order.CustomerID, &order.DeliveryService,
		&order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
	)
	if err != nil {
		return domain.Order{}, fmt.Errorf("Заказ %s не найден: %w", uid, err)
	}

	if err := json.Unmarshal(deliveryJSON, &order.Delivery); err != nil {
		return domain.Order{}, fmt.Errorf("ошибка десериализации delivery: %w", err)
	}
	if err := json.Unmarshal(paymentJSON, &order.Payment); err != nil {
		return domain.Order{}, fmt.Errorf("ошибка десериализации payment: %w", err)
	}
	if err := json.Unmarshal(itemsJSON, &order.Items); err != nil {
		return domain.Order{}, fmt.Errorf("ошибка десериализации items: %w", err)
	}

	return order, nil
}

// Возвращает все заказы.
func (r *PostgresRepository) FindAll(ctx context.Context) ([]domain.Order, error) {

	const query = `
		SELECT
			order_uid, track_number, entry, delivery, payment, items,
			locale, internal_signature, customer_id, delivery_service,
			shardkey, sm_id, date_created, oof_shard
		FROM orders
		ORDER BY date_created DESC
	`

	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("ошибка запроса всех заказов: %w", err)
	}
	defer rows.Close()

	var orders []domain.Order

	for rows.Next() {
		var order domain.Order
		var deliveryJSON, paymentJSON, itemsJSON []byte

		if err := rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry,
			&deliveryJSON, &paymentJSON, &itemsJSON, &order.Locale,
			&order.InternalSignature, &order.CustomerID, &order.DeliveryService,
			&order.Shardkey, &order.SmID, &order.DateCreated, &order.OofShard,
		); err != nil {
			log.Printf("Пропуск строки при сконировании: %v\n", err)
			continue
		}

		// Пропускаем строку если не удаётся десериализовать вложенные поля
		if err := json.Unmarshal(deliveryJSON, &order.Delivery); err != nil {
			log.Printf("Ошибка delivery JSON. ID: %s, %v\n", order.OrderUID, err)
			continue
		}

		if err := json.Unmarshal(paymentJSON, &order.Payment); err != nil {
			log.Printf("Ошибка payment JSON. ID: %s, %v\n", order.OrderUID, err)
			continue
		}

		if err := json.Unmarshal(itemsJSON, &order.Items); err != nil {
			log.Printf("Ошибка items JSON. ID: %s, %v\n", order.OrderUID, err)
			continue
		}

		orders = append(orders, order)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Ошибка итерации строк: %w", err)
	}

	return orders, nil
}
