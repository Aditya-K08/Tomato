package api

import (
	"math"
	"time"
)

func cloneOrder(order Order) Order {
	order.DeliveryLocation = cloneLocation(order.DeliveryLocation)
	if order.RiderLocationAt != nil {
		at := *order.RiderLocationAt
		order.RiderLocationAt = &at
	}
	if order.RiderLocation != nil {
		location := *order.RiderLocation
		order.RiderLocation = &location
	}
	return order
}

func cloneLocation(location *Location) *Location {
	if location == nil {
		return nil
	}
	copy := *location
	return &copy
}

// PopulateETA adds a coarse direct-distance estimate when both locations exist.
// Production routing can replace this estimate with a traffic-aware provider.
func PopulateETA(order Order) Order {
	order = cloneOrder(order)
	if order.Status == Delivered || order.Status == Cancelled {
		order.RiderLocation = nil
		order.RiderLocationAt = nil
		order.ETASeconds = nil
		return order
	}
	if order.RiderLocationAt != nil && time.Since(*order.RiderLocationAt) >= LocationMaxAge {
		order.RiderLocation = nil
	}
	if order.RiderLocation == nil || order.DeliveryLocation == nil {
		order.ETASeconds = nil
		return order
	}
	const routeFactor = 1.3
	const averageSpeedMetersPerSecond = 5.5
	meters := distanceMeters(*order.RiderLocation, *order.DeliveryLocation)
	if order.Status == Ready {
		meters = distanceMeters(*order.RiderLocation, order.RestaurantLocation) + distanceMeters(order.RestaurantLocation, *order.DeliveryLocation)
	}
	seconds := int64(math.Ceil(meters * routeFactor / averageSpeedMetersPerSecond))
	if seconds < 1 {
		seconds = 1
	}
	order.ETASeconds = &seconds
	return order
}

func distanceMeters(a, b Location) float64 {
	// Haversine distance in meters accounts for longitude convergence by latitude.
	const earthRadiusMeters = 6371000
	toRadians := func(degrees float64) float64 { return degrees * math.Pi / 180 }
	dLat := toRadians(b.Lat - a.Lat)
	dLng := toRadians(b.Lng - a.Lng)
	lat1, lat2 := toRadians(a.Lat), toRadians(b.Lat)
	h := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLng/2)*math.Sin(dLng/2)
	h = math.Max(0, math.Min(1, h))
	return earthRadiusMeters * 2 * math.Asin(math.Sqrt(h))
}
