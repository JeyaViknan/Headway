package api

import (
	"testing"
	"time"
)

func TestDiagnoseRanksTheCauseNotTheCompetition(t *testing.T) {
	now := time.Now()
	later := now.Add(30 * time.Second)
	owner := "w1"
	rep := &whyReport{
		Weight:    1,
		FairShare: fairShare{BusyTenants: 3, WeightTotal: 5, Share: 0.2},
		Endpoints: []endpointWhy{
			// Throttled by the partner: its due events are explained by the 429, not by fair share.
			{ID: "limited", Enabled: true, Owner: &owner, LeaseValid: true, Circuit: "closed", PausedUntil: &later, DueEvents: 90, RatePerSec: 100},
			{ID: "other", Enabled: true, Owner: &owner, LeaseValid: true, Circuit: "closed", DueEvents: 10, RatePerSec: 100},
			{ID: "off", Enabled: false, Circuit: "closed", DueEvents: 5},
		},
	}
	got := diagnose(rep, now)
	if len(got) != 3 || got[0].Code != "partner_rate_limited" || got[0].Events != 90 {
		t.Fatalf("%+v", got)
	}
	if got[1].Code != "fair_share" || got[1].Events != 10 {
		t.Fatalf("fair share should only count dispatchable work: %+v", got[1])
	}
	if got[2].Code != "endpoint_disabled" || got[2].Endpoint != "off" {
		t.Fatalf("%+v", got[2])
	}
	// A disabled endpoint gets no other reason, even without an owner.
	for _, r := range got {
		if r.Endpoint == "off" && r.Code != "endpoint_disabled" {
			t.Fatalf("disabled endpoint also blamed for %s", r.Code)
		}
	}
}
