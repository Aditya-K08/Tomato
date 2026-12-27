package api

import "time"

const (
	Placed               = "PLACED"
	Accepted             = "ACCEPTED"
	Ready                = "READY"
	PickedUp             = "PICKED_UP"
	Delivered            = "DELIVERED"
	Cancelled            = "CANCELLED"
	LocationMaxAge       = 60 * time.Second
	OfferLifetime        = 30 * time.Second
	DispatchRadiusMeters = 5000
)

// Assignment is a property of a READY order. The rider must explicitly
// confirm pickup. Both repositories check these rules under the order lock.
func LegalTransition(current, next, paid, rider string) bool {
	switch current {
	case Placed:
		return next == Cancelled || (next == Accepted && paid == "succeeded")
	case Accepted:
		return next == Cancelled || next == Ready && paid == "succeeded"
	case Ready:
		return next == PickedUp && rider != ""
	case PickedUp:
		return next == Delivered
	}
	return false
}

func canChange(p *identity, o Order, next string) bool {
	switch p.Role {
	case "admin":
		return true
	case "customer":
		return p.Subject == o.CustomerID && next == Cancelled
	case "restaurant":
		return p.Subject == o.RestaurantID && (next == Accepted || next == Ready || next == Cancelled)
	case "rider":
		return p.Subject == o.RiderID && (next == PickedUp || next == Delivered)
	}
	return false
}
