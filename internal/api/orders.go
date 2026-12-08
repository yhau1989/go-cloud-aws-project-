package api

import (
	"net/http"
	"strconv"

	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
	"github.com/samuel/orderflow/internal/service"
)

func (s *Server) principal(r *http.Request, permission string) (security.Principal, error) {
	token, err := security.BearerToken(r.Header.Get("Authorization"))
	if err != nil {
		return security.Principal{}, domain.NewAuthError("malformed authorization header")
	}
	principal, err := s.container.Tokens.Verify(token)
	if err != nil {
		return security.Principal{}, err
	}
	if err := principal.Require(permission); err != nil {
		return security.Principal{}, err
	}
	return principal, nil
}

func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:write"); err != nil {
		writeError(w, r, err)
		return
	}
	var payload createOrderRequest
	if err := decodeJSON(r, &payload); err != nil {
		writeError(w, r, err)
		return
	}
	parsed, err := parseCreate(payload)
	if err != nil {
		writeError(w, r, err)
		return
	}

	command := service.CreateOrderCommand{CustomerID: parsed.CustomerID, Currency: parsed.Currency}
	for _, line := range parsed.Lines {
		command.Lines = append(command.Lines, service.LineInput{
			SKU:       line.SKU,
			Quantity:  line.Quantity,
			UnitPrice: line.UnitPrice,
		})
	}
	order, err := s.container.Orders.Create(r.Context(), command)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/orders/"+order.OrderID.String())
	writeJSON(w, http.StatusCreated, toOrderResponse(order))
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:read"); err != nil {
		writeError(w, r, err)
		return
	}
	orderID, err := parseUUIDParam(r.PathValue("order_id"), "order_id")
	if err != nil {
		writeError(w, r, err)
		return
	}
	order, err := s.container.Orders.Get(r.Context(), orderID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderResponse(order))
}

func (s *Server) listOrders(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:read"); err != nil {
		writeError(w, r, err)
		return
	}
	customerID, err := security.NormaliseText(r.URL.Query().Get("customer_id"), 64)
	if err != nil {
		writeError(w, r, newValidationFailure("customer_id", err.Error(), "invalid_value"))
		return
	}
	if customerID == "" {
		writeError(w, r, newValidationFailure("customer_id", "customer_id is required", "invalid_value"))
		return
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 200 {
			writeError(w, r, newValidationFailure("limit", "must be between 1 and 200", "invalid_value"))
			return
		}
		limit = parsed
	}

	orders, err := s.container.Orders.ListCustomerOrders(r.Context(), customerID, nil, limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	data := make([]OrderResponse, 0, len(orders))
	for _, order := range orders {
		data = append(data, toOrderResponse(order))
	}
	writeJSON(w, http.StatusOK, OrderListResponse{
		Data: data,
		Meta: PageMeta{Count: len(orders), Limit: limit},
	})
}

func (s *Server) placeOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:transition"); err != nil {
		writeError(w, r, err)
		return
	}
	orderID, err := parseUUIDParam(r.PathValue("order_id"), "order_id")
	if err != nil {
		writeError(w, r, err)
		return
	}
	order, err := s.container.Orders.Place(r.Context(), orderID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderResponse(order))
}

func (s *Server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:transition"); err != nil {
		writeError(w, r, err)
		return
	}
	orderID, err := parseUUIDParam(r.PathValue("order_id"), "order_id")
	if err != nil {
		writeError(w, r, err)
		return
	}
	var reason *string
	if r.ContentLength > 0 {
		var payload cancelOrderRequest
		if err := decodeJSON(r, &payload); err != nil {
			writeError(w, r, err)
			return
		}
		if payload.Reason != nil && len([]rune(*payload.Reason)) > 280 {
			writeError(w, r, newValidationFailure("reason", "must be at most 280 characters", "invalid_value"))
			return
		}
		reason = payload.Reason
	}
	order, err := s.container.Orders.Cancel(r.Context(), orderID, reason)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderResponse(order))
}

func (s *Server) shipOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:transition"); err != nil {
		writeError(w, r, err)
		return
	}
	orderID, err := parseUUIDParam(r.PathValue("order_id"), "order_id")
	if err != nil {
		writeError(w, r, err)
		return
	}
	var payload shipOrderRequest
	if err := decodeJSON(r, &payload); err != nil {
		writeError(w, r, err)
		return
	}
	if payload.Carrier == "" || len([]rune(payload.Carrier)) > 64 {
		writeError(w, r, newValidationFailure("carrier", "must be between 1 and 64 characters", "invalid_value"))
		return
	}
	if !trackingPattern.MatchString(payload.TrackingCode) {
		writeError(w, r, newValidationFailure("tracking_code", "invalid tracking code", "invalid_value"))
		return
	}
	order, err := s.container.Orders.Ship(r.Context(), orderID, payload.Carrier, payload.TrackingCode)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toOrderResponse(order))
}

func (s *Server) deleteOrder(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:read"); err != nil {
		writeError(w, r, err)
		return
	}
	writeError(w, r, domain.NewNotFound(
		"orders are never hard deleted; use POST /v1/orders/{id}/cancel",
		domain.Field("order_id", r.PathValue("order_id")),
	))
}
