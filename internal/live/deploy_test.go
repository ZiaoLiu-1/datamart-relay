package live

import "testing"

func TestDeploymentBaselinesSurviveRestart(t *testing.T) {
	m := &Meter{fields: map[string]any{"redelivered": float64(398)}}
	m.BeginDeployment("A")
	at := m.fields["deployment_started_at"]
	m.Add("redelivered", 3)
	m.BeginDeployment("A")
	if m.fields["deployment_started_at"] != at || m.Get("base_redelivered") != 398 {
		t.Fatal("same build lost its original baseline")
	}
	m.BeginDeployment("B")
	if m.Get("base_redelivered") != 401 || m.Get("redelivered") != 401 {
		t.Fatal("new build did not preserve lifetime totals")
	}
}
