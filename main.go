package main

import (
	"fmt"

	"github.com/laurentketterle-hub/pgx-1/pgxpool"
)

func main() {
	// Create a pool with MaxConns=5 and a simple dialer for demonstration.
	pool := pgxpool.NewPool(5, pgxpool.SimpleDialFunc())
	defer pool.Close()

	stat := pool.Stat()
	fmt.Printf("Pool: MaxConns=%d Active=%d Idle=%d InFlight=%d\n",
		stat.MaxConns, stat.ActiveConns, stat.IdleConns, stat.InFlightConns)
}
