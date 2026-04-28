package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	CustomerCount  = 10_000_000
	OrderCount     = 50_000_000
	OrderItemCount = 100_000_000
	BatchSize      = 10_000
	WorkerCount    = 12
)

type TmpCustomer struct {
	ID        int64      `gorm:"primaryKey;column:id"`
	Email     string     `gorm:"column:email"`
	FirstName string     `gorm:"column:first_name"`
	LastName  string     `gorm:"column:last_name"`
	City      string     `gorm:"column:city"`
	CreatedAt time.Time  `gorm:"column:created_at"`
	Orders    []TmpOrder `gorm:"foreignKey:CustomerID"`
}

func (TmpCustomer) TableName() string { return "tmp_customers" }

type TmpOrder struct {
	ID          int64          `gorm:"primaryKey;column:id"`
	CustomerID  int64          `gorm:"column:customer_id"`
	Status      string         `gorm:"column:status"`
	TotalAmount float64        `gorm:"column:total_amount"`
	CreatedAt   time.Time      `gorm:"column:created_at"`
	Customer    TmpCustomer    `gorm:"foreignKey:CustomerID"`
	Items       []TmpOrderItem `gorm:"foreignKey:OrderID"`
}

func (TmpOrder) TableName() string { return "tmp_orders" }

type TmpOrderItem struct {
	ID          int64     `gorm:"primaryKey;column:id"`
	OrderID     int64     `gorm:"column:order_id"`
	ProductName string    `gorm:"column:product_name"`
	Quantity    int       `gorm:"column:quantity"`
	UnitPrice   float64   `gorm:"column:unit_price"`
	LineTotal   float64   `gorm:"column:line_total"`
	CreatedAt   time.Time `gorm:"column:created_at"`
}

func (TmpOrderItem) TableName() string { return "tmp_order_items" }

func main() {
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		os.Getenv("POSTGRES_USER"),
		os.Getenv("POSTGRES_PASSWORD"),
		os.Getenv("POSTGRES_HOST"),
		os.Getenv("POSTGRES_PORT"),
		os.Getenv("POSTGRES_DATABASE"),
	)

	ctx := context.Background()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		log.Fatalf("Unable to parse DSN: %v", err)
	}
	config.MaxConns = int32(WorkerCount + 5)

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer pool.Close()

	setupSchema(ctx, pool)

	fmt.Println("Starting data insertion...")

	start := time.Now()
	insertCustomers(ctx, pool)
	fmt.Printf("Inserted %d customers in %v\n", CustomerCount, time.Since(start))

	start = time.Now()
	insertOrders(ctx, pool)
	fmt.Printf("Inserted %d orders in %v\n", OrderCount, time.Since(start))

	start = time.Now()
	insertOrderItems(ctx, pool)
	fmt.Printf("Inserted %d order items in %v\n", OrderItemCount, time.Since(start))

	// Create Indexes
	fmt.Println("Creating indexes...")
	createIndexes(ctx, pool)

	benchmarkQueries(dsn)

	// fmt.Println("Cleaning up tables...")
	// cleanupSchema(ctx, pool)
}

func setupSchema(ctx context.Context, pool *pgxpool.Pool) {
	queries := []string{
		"DROP TABLE IF EXISTS tmp_order_items",
		"DROP TABLE IF EXISTS tmp_orders",
		"DROP TABLE IF EXISTS tmp_customers",
		`CREATE UNLOGGED TABLE tmp_customers (
			id BIGSERIAL PRIMARY KEY,
			email VARCHAR(255),
			first_name VARCHAR(100),
			last_name VARCHAR(100),
			city VARCHAR(100),
			created_at TIMESTAMPTZ DEFAULT NOW()
		)`,
		`CREATE UNLOGGED TABLE tmp_orders (
			id BIGSERIAL PRIMARY KEY,
			customer_id BIGINT,
			status VARCHAR(50),
			total_amount DECIMAL(12,2),
			created_at TIMESTAMPTZ DEFAULT NOW()
		)`,
		`CREATE UNLOGGED TABLE tmp_order_items (
			id BIGSERIAL PRIMARY KEY,
			order_id BIGINT,
			product_name VARCHAR(255),
			quantity INT,
			unit_price DECIMAL(12,2),
			line_total DECIMAL(12,2),
			created_at TIMESTAMPTZ DEFAULT NOW()
		)`,
	}
	for _, q := range queries {
		_, err := pool.Exec(ctx, q)
		if err != nil {
			log.Fatalf("Setup failed at %s: %v", q, err)
		}
	}
}

func createIndexes(ctx context.Context, pool *pgxpool.Pool) {
	indexes := []string{
		"CREATE INDEX idx_tmp_orders_customer_id ON tmp_orders(customer_id)",
		"CREATE INDEX idx_tmp_order_items_order_id ON tmp_order_items(order_id)",
	}
	for _, idx := range indexes {
		fmt.Printf("Running: %s\n", idx)
		_, err := pool.Exec(ctx, idx)
		if err != nil {
			log.Printf("Index creation failed: %v", err)
		}
	}
}

func insertCustomers(ctx context.Context, pool *pgxpool.Pool) {
	wg := sync.WaitGroup{}
	jobs := make(chan [][]any, WorkerCount)

	for w := 0; w < WorkerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				_, err := pool.CopyFrom(ctx, pgx.Identifier{"tmp_customers"},
					[]string{"email", "first_name", "last_name", "city", "created_at"},
					pgx.CopyFromRows(batch))
				if err != nil {
					log.Printf("CopyFrom failed: %v", err)
				}
			}
		}()
	}

	cities := []string{"New York", "London", "Tokyo", "Berlin", "Paris", "San Francisco", "Sydney"}
	now := time.Now()

	for i := 0; i < CustomerCount; i += BatchSize {
		batch := make([][]any, 0, BatchSize)
		for j := 0; j < BatchSize && (i+j) < CustomerCount; j++ {
			id := i + j + 1
			batch = append(batch, []any{
				fmt.Sprintf("user%d@example.com", id),
				fmt.Sprintf("First%d", id),
				fmt.Sprintf("Last%d", id),
				cities[rand.Intn(len(cities))],
				now,
			})
		}
		jobs <- batch
		if i%1_000_000 == 0 {
			fmt.Printf("Queued %d/10M customers...\n", i)
		}
	}
	close(jobs)
	wg.Wait()
}

func insertOrders(ctx context.Context, pool *pgxpool.Pool) {
	wg := sync.WaitGroup{}
	jobs := make(chan [][]any, WorkerCount)

	for w := 0; w < WorkerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				_, err := pool.CopyFrom(ctx, pgx.Identifier{"tmp_orders"},
					[]string{"customer_id", "status", "total_amount", "created_at"},
					pgx.CopyFromRows(batch))
				if err != nil {
					log.Printf("CopyFrom failed: %v", err)
				}
			}
		}()
	}

	statuses := []string{"PENDING", "COMPLETED", "SHIPPED", "CANCELLED"}
	now := time.Now()

	for i := 0; i < OrderCount; i += BatchSize {
		batch := make([][]any, 0, BatchSize)
		for j := 0; j < BatchSize && (i+j) < OrderCount; j++ {
			batch = append(batch, []any{
				int64(rand.Intn(CustomerCount) + 1),
				statuses[rand.Intn(len(statuses))],
				rand.Float64() * 500,
				now,
			})
		}
		jobs <- batch
		if i%5_000_000 == 0 {
			fmt.Printf("Queued %d/50M orders...\n", i)
		}
	}
	close(jobs)
	wg.Wait()
}

func insertOrderItems(ctx context.Context, pool *pgxpool.Pool) {
	wg := sync.WaitGroup{}
	jobs := make(chan [][]any, WorkerCount)

	for w := 0; w < WorkerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batch := range jobs {
				_, err := pool.CopyFrom(ctx, pgx.Identifier{"tmp_order_items"},
					[]string{"order_id", "product_name", "quantity", "unit_price", "line_total", "created_at"},
					pgx.CopyFromRows(batch))
				if err != nil {
					log.Printf("CopyFrom failed: %v", err)
				}
			}
		}()
	}

	products := []string{"Laptop", "Phone", "Tablet", "Monitor", "Keyboard", "Mouse", "Headset"}
	now := time.Now()

	for i := 0; i < OrderItemCount; i += BatchSize {
		batch := make([][]any, 0, BatchSize)
		for j := 0; j < BatchSize && (i+j) < OrderItemCount; j++ {
			qty := rand.Intn(5) + 1
			price := rand.Float64() * 100
			batch = append(batch, []any{
				int64(rand.Intn(OrderCount) + 1),
				products[rand.Intn(len(products))],
				qty,
				price,
				float64(qty) * price,
				now,
			})
		}
		jobs <- batch
		if i%10_000_000 == 0 {
			fmt.Printf("Queued %d/100M order items...\n", i)
		}
	}
	close(jobs)
	wg.Wait()
}

func benchmarkQueries(dsn string) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		log.Fatalf("GORM failed: %v", err)
	}

	fmt.Println("\n--- BENCHMARK QUERIES (GORM) ---")

	// Get a customer by ID.
	var cust TmpCustomer
	start := time.Now()
	db.First(&cust, rand.Intn(CustomerCount)+1)
	fmt.Printf("1. Simple Lookup (Customer ID %d): %v\n", cust.ID, time.Since(start))

	// Get an order and preload its customer.
	var order TmpOrder
	start = time.Now()
	db.Preload("Customer").First(&order, rand.Intn(OrderCount)+1)
	fmt.Printf("2. 2-Table Join (Order ID %d, Customer %s): %v\n", order.ID, order.Customer.Email, time.Since(start))

	// Top 10 customers by total spending
	type Result struct {
		ID        int64
		FirstName string
		Total     float64
	}
	var results []Result
	start = time.Now()
	db.Table("tmp_customers").
		Select("tmp_customers.id, tmp_customers.first_name, SUM(tmp_order_items.line_total) as total").
		Joins("JOIN tmp_orders ON tmp_orders.customer_id = tmp_customers.id").
		Joins("JOIN tmp_order_items ON tmp_order_items.order_id = tmp_orders.id").
		Group("tmp_customers.id, tmp_customers.first_name").
		Order("total DESC").
		Limit(10).
		Scan(&results)

	fmt.Printf("3. 3-Table Aggregation (Top 10 Spenders across 160M rows): %v\n", time.Since(start))
	for i, r := range results {
		fmt.Printf("   #%d: ID %d (%s) - $%.2f\n", i+1, r.ID, r.FirstName, r.Total)
	}

	// Fetch all 10M customers without a limit
	fmt.Println("\n4. Large Data Test: Fetching ALL 10M customers (Memory Intensive)...")
	var allCustomers []TmpCustomer
	start = time.Now()
	err = db.Find(&allCustomers).Error
	if err != nil {
		fmt.Printf("   Error or OOM during large fetch: %v\n", err)
	} else {
		fmt.Printf("   Successfully fetched %d rows in %v\n", len(allCustomers), time.Since(start))
	}

	// Fetch all 10M customers in batches
	fmt.Println("\n5. Batched Data Test: Fetching ALL 10M customers in batches...")
	var batchedCustomers []TmpCustomer
	batchedCustomers = make([]TmpCustomer, 0, CustomerCount)
	start = time.Now()

	var batchResults []TmpCustomer
	err = db.Model(&TmpCustomer{}).FindInBatches(&batchResults, BatchSize, func(tx *gorm.DB, batch int) error {
		batchedCustomers = append(batchedCustomers, batchResults...)
		if batch%10 == 0 || len(batchedCustomers) == CustomerCount {
			fmt.Printf("   Processed batch %d (%d rows total)...\r", batch, len(batchedCustomers))
		}
		return nil
	}).Error

	if err != nil {
		fmt.Printf("\n   Error during batched fetch: %v\n", err)
	} else {
		fmt.Printf("\n   Successfully fetched %d rows in batches in %v\n", len(batchedCustomers), time.Since(start))
	}
}

func cleanupSchema(ctx context.Context, pool *pgxpool.Pool) {
	pool.Exec(ctx, "DROP TABLE tmp_order_items")
	pool.Exec(ctx, "DROP TABLE tmp_orders")
	pool.Exec(ctx, "DROP TABLE tmp_customers")
}
