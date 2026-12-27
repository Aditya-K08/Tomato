package api

import (
	"testing"
	"time"
)

func TestOfflineSnapshotAndDelay(t *testing.T) {
	seen := time.Now().Add(-LocationMaxAge)
	o := PopulateETA(Order{Status: PickedUp, RiderID: "rider", RiderLocation: &Location{Lat: 1}, RiderLocationAt: &seen, DeliveryLocation: &Location{Lat: 1.1}})
	if o.RiderLocation != nil || o.ETASeconds != nil {
		t.Fatal("stale coordinates or ETA")
	}
	if reason, _ := (supportTools{}).classifyDelay(o); reason != "RIDER_OFFLINE" {
		t.Fatal(reason)
	}
}

func TestLegalTransitions(t *testing.T) {
	states := []string{Placed, Accepted, Ready, PickedUp, Delivered, Cancelled}
	legal := map[[2]string]bool{
		{Placed, Accepted}: true, {Placed, Cancelled}: true, {Accepted, Ready}: true,
		{Accepted, Cancelled}: true, {Ready, PickedUp}: true, {PickedUp, Delivered}: true,
	}
	for _, from := range states {
		for _, to := range states {
			if LegalTransition(from, to, "succeeded", "assigned") != legal[[2]string{from, to}] {
				t.Errorf("%s to %s", from, to)
			}
		}
	}
	if LegalTransition(Ready, PickedUp, "succeeded", "") || LegalTransition(Placed, Accepted, "pending", "") {
		t.Fatal("missing precondition")
	}
}
