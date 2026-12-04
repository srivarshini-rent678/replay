package procurement

import (
	"encoding/json"
	"net/http"
	"sync"
)

// Quote is one vendor's offer.
type Quote struct {
	Vendor     string `json:"vendor"`
	PriceCents int    `json:"price_cents"`
}

// Order is a purchase order in the ERP.
type Order struct {
	ID         int    `json:"id"`
	Vendor     string `json:"vendor"`
	PriceCents int    `json:"price_cents"`
}

// Mocks returns an HTTP handler that stands in for the quotes service and the
// ERP. It keeps its orders in memory.
//
//	GET  /quotes        offers from three vendors
//	POST /orders        creates an order; needs an Idempotency-Key header, and
//	                    returns the existing order if the key was used before
//	GET  /orders/count  number of orders created
func Mocks() http.Handler {
	var mu sync.Mutex
	orders := map[string]Order{} // by idempotency key

	mux := http.NewServeMux()
	mux.HandleFunc("GET /quotes", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, []Quote{{"Acme", 920_000}, {"Initech", 990_000}, {"Globex", 875_000}})
	})
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
			return
		}
		var order Order
		if err := json.NewDecoder(r.Body).Decode(&order); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if existing, ok := orders[key]; ok {
			writeJSON(w, http.StatusOK, existing)
			return
		}
		order.ID = len(orders) + 1
		orders[key] = order
		writeJSON(w, http.StatusCreated, order)
	})
	mux.HandleFunc("GET /orders/count", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]int{"count": len(orders)})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
