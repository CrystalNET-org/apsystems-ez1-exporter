package main

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// gather returns the value of channel 1 (or the only series) per metric name.
func gather(t *testing.T, output *outputSnapshot) map[string]float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(newCollector(output, &statusSnapshot{}))
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]float64{}
	for _, f := range families {
		values[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
	}
	return values
}

func TestEnergyLeftOutUntilFirstReading(t *testing.T) {
	for name, night := range map[string]bool{"restart at night": true, "inverter unreachable": false} {
		t.Run(name, func(t *testing.T) {
			output := &outputSnapshot{}
			output.setPowerUnknown(night, !night)

			got := gather(t, output)
			for _, metric := range []string{"ez1_energy_lifetime_kwh", "ez1_energy_since_startup_kwh"} {
				if v, ok := got[metric]; ok {
					t.Errorf("%s = %v before the first successful poll, want no series", metric, v)
				}
			}
			if v, ok := got["ez1_power_watts"]; !ok || v != 0 {
				t.Errorf("ez1_power_watts = %v (present: %v), want 0", v, ok)
			}
		})
	}
}

func TestEnergyKeptAfterFailedPoll(t *testing.T) {
	output := &outputSnapshot{}
	output.setSuccess(outputData{P1: 120, E1: 0.4, Te1: 332.7}, true)
	output.setPowerUnknown(false, true)

	got := gather(t, output)
	if got["ez1_energy_lifetime_kwh"] != 332.7 || got["ez1_energy_since_startup_kwh"] != 0.4 {
		t.Errorf("energy counters = %v / %v, want the last reading 332.7 / 0.4", got["ez1_energy_lifetime_kwh"], got["ez1_energy_since_startup_kwh"])
	}
	if got["ez1_power_watts"] != 0 {
		t.Errorf("ez1_power_watts = %v after a failed poll, want 0", got["ez1_power_watts"])
	}
}
