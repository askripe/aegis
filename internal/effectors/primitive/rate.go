package primitive

// RatePolicy is manifest metadata consumed by the shared RLM implementation.
// Primitive does not maintain a second local limiter.
type RatePolicy struct {
	Rate       float64 `json:"rate"`
	Burst      int     `json:"burst"`
	ReserveMax int     `json:"reserve_max"`
}

// DefaultRatePolicies publishes the normative cross-instance defaults.
func DefaultRatePolicies() map[string]RatePolicy {
	return map[string]RatePolicy{
		"grafana.read":         {Rate: 10, Burst: 20, ReserveMax: 20},
		"grafana.render_panel": {Rate: 0.5, Burst: 2, ReserveMax: 2},
		"metrics.query":        {Rate: 10, Burst: 20, ReserveMax: 20},
		"logs.query_range":     {Rate: 5, Burst: 10, ReserveMax: 10},
		"youtrack.read":        {Rate: 5, Burst: 10, ReserveMax: 10},
		"youtrack.write":       {Rate: 2, Burst: 4, ReserveMax: 4},
	}
}
