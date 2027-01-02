package handoff

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

type kubeFixture struct {
	data             map[string]string
	selector, marker string
	annotations      map[string]string
}

func (k *kubeFixture) Get(_ context.Context, path string, out any) error {
	var doc string
	switch {
	case strings.HasSuffix(path, "/configmaps/galpi-sql-handoff"):
		data, _ := json.Marshal(k.data)
		doc = fmt.Sprintf(`{"metadata":{"name":"galpi-sql-handoff","namespace":"ns","uid":"record","resourceVersion":"1"},"data":%s}`, data)
	case strings.HasSuffix(path, "/services/galpi-sql"):
		annotations := k.annotations
		if annotations == nil {
			annotations = map[string]string{sourceMarker: "blue", cutoverMarker: k.marker}
		}
		raw, _ := json.Marshal(annotations)
		doc = fmt.Sprintf(`{"metadata":{"name":"galpi-sql","namespace":"ns","uid":"svc","annotations":%s},
  "spec":{"selector":{"%s":%q,"%s":"0"},"ports":[{"port":8081}]}}`, raw, clusterLabel, k.selector, generationLabel)
	case strings.Contains(path, "/pods?"):
		doc = fmt.Sprintf(`{"items":[{"metadata":{"namespace":"ns","uid":"pod","labels":{"%s":%q,"%s":"0"}},
  "spec":{"containers":[{"ports":[{"name":"http","containerPort":8081}]}]},
  "status":{"phase":"Running","podIP":"10.0.0.1","conditions":[{"type":"Ready","status":"True"}]}}]}`, clusterLabel, k.selector, generationLabel)
	default:
		return fmt.Errorf("unexpected path %s", path)
	}
	return json.Unmarshal([]byte(doc), out)
}

func (k *kubeFixture) Put(_ context.Context, _ string, value, _ any) error {
	return json.Unmarshal(value.(map[string]json.RawMessage)["data"], &k.data)
}

func TestControllerHandoff(t *testing.T) {
	ctx := t.Context()
	k := &kubeFixture{selector: "blue", data: map[string]string{"serviceUID": "svc", "sourceUID": "blue"}}
	g := newGateway()
	c := handoffController{api: k, gateway: g, ns: "ns", service: "galpi-sql", serviceUID: "svc", source: "blue"}
	if err := c.sync(ctx); err != nil || g.admit(ctx) != "10.0.0.1:8081" {
		t.Fatal(err, g.status)
	}
	k.data["phase"] = "drain"
	k.data["operation"] = strings.Repeat("a", 64)
	k.data["targetUID"] = "green"
	if err := c.sync(ctx); err != nil || k.data["ack"] != "" || len(g.hosts) != 0 {
		t.Fatal("early acknowledgement", err)
	}
	g.status.InFlight--
	if err := c.sync(ctx); err != nil || k.data["ack"] != k.data["operation"] || len(g.hosts) != 0 {
		t.Fatal("drain", err)
	}
	k.selector = "green"
	if err := c.sync(ctx); err == nil || len(g.hosts) != 0 {
		t.Fatal("missing cutover evidence accepted")
	}
	k.marker = strings.Repeat("b", 64)
	if err := c.sync(ctx); err != nil || g.status.Phase != "green" || len(g.hosts) != 1 {
		t.Fatal("green", err)
	}
	k.annotations = map[string]string{cutoverMarker: k.marker}
	if err := c.sync(ctx); err != nil || len(g.hosts) != 1 {
		t.Fatal("lost verified Green after arming", err)
	}
	k.selector = "blue"
	if err := c.sync(ctx); err == nil || len(g.hosts) != 0 {
		t.Fatal("reopened sealed source")
	}
}

func TestControllerFirstGreenObservationAfterArming(t *testing.T) {
	old := strings.Repeat("a", 64)
	fresh := strings.Repeat("b", 64)
	k := &kubeFixture{selector: "blue", data: map[string]string{"serviceUID": "svc", "sourceUID": "blue"},
		annotations: map[string]string{cutoverMarker: old, armedMarker: old}}
	c := handoffController{api: k, gateway: newGateway(), ns: "ns", service: "galpi-sql", serviceUID: "svc", source: "blue"}
	if err := c.sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	k.data["phase"], k.data["operation"], k.data["targetUID"] = "drain", strings.Repeat("c", 64), "green"
	if err := c.sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	k.selector = "green"
	for _, ann := range []map[string]string{
		{cutoverMarker: old, armedMarker: fresh},
		{cutoverMarker: fresh, armedMarker: old},
		{cutoverMarker: fresh, armedMarker: fresh, sourceMarker: "other"},
		{cutoverMarker: fresh},
	} {
		k.annotations = ann
		if err := c.sync(t.Context()); err == nil || len(c.gateway.hosts) != 0 {
			t.Fatal("accepted invalid evidence", ann)
		}
	}
	k.annotations = map[string]string{cutoverMarker: fresh, armedMarker: fresh}
	if err := c.sync(t.Context()); err != nil || len(c.gateway.hosts) != 1 {
		t.Fatal(err)
	}
	k.annotations[cutoverMarker] = strings.Repeat("d", 64)
	if err := c.sync(t.Context()); err == nil || len(c.gateway.hosts) != 0 {
		t.Fatal("accepted changed digest")
	}
}

func TestControllerCannotInferFreshArmingWithoutBlueBaseline(t *testing.T) {
	op := strings.Repeat("a", 64)
	k := &kubeFixture{
		selector: "green",
		data: map[string]string{
			"serviceUID": "svc", "sourceUID": "blue", "targetUID": "green",
			"phase": "drain", "operation": op, "ack": op,
		},
		annotations: map[string]string{cutoverMarker: strings.Repeat("b", 64), armedMarker: strings.Repeat("c", 64)},
	}
	c := handoffController{api: k, gateway: newGateway(), ns: "ns", service: "galpi-sql", serviceUID: "svc", source: "blue"}
	if err := c.sync(t.Context()); err == nil || len(c.gateway.hosts) != 0 {
		t.Fatal("accepted unverified guard stamps without observing Blue")
	}
}
