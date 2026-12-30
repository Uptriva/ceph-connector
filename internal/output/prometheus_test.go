package output

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/uptriva/ceph-connector/internal/config"
	"github.com/uptriva/ceph-connector/internal/model"
)

func TestPrometheusRender(t *testing.T) {
	out := NewPrometheusOutput(config.PrometheusOutput{Listen: ":0"})
	ts := time.Unix(1700000000, 0).UTC()
	err := out.SendBatch(context.Background(), []model.Item{
		model.MetricSample{Ts: ts, Name: "ceph_osd_up", Labels: map[string]string{"osd": "osd.0", "host": "osdhost1"}, Value: 1},
		model.MetricSample{Ts: ts, Name: "ceph_osd_up", Labels: map[string]string{"osd": "osd.1", "host": "osdhost1"}, Value: 0},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	rendered := out.render()
	if !strings.Contains(rendered, `ceph_osd_up{host="osdhost1",osd="osd.0"} 1`) {
		t.Fatalf("missing first series:\n%s", rendered)
	}
	if !strings.Contains(rendered, `ceph_osd_up{host="osdhost1",osd="osd.1"} 0`) {
		t.Fatalf("missing second series:\n%s", rendered)
	}
	if strings.Count(rendered, "# TYPE ceph_osd_up") != 1 {
		t.Fatalf("TYPE header should appear once:\n%s", rendered)
	}
}

func TestPrometheusOverwriteSameSeries(t *testing.T) {
	out := NewPrometheusOutput(config.PrometheusOutput{Listen: ":0"})
	ts := time.Now().UTC()
	sample := model.MetricSample{Ts: ts, Name: "ceph_pool_percent_used", Labels: map[string]string{"host": "osdhost1"}, Value: 10}
	out.SendBatch(context.Background(), []model.Item{sample})
	sample.Value = 42
	out.SendBatch(context.Background(), []model.Item{sample})
	rendered := out.render()
	if !strings.Contains(rendered, "} 42 ") {
		t.Fatalf("series should be overwritten with latest value:\n%s", rendered)
	}
	if strings.Contains(rendered, "} 10 ") {
		t.Fatalf("stale value should be gone:\n%s", rendered)
	}
}

func TestLabelEscaping(t *testing.T) {
	if got := escapeLabel(`a"b\c` + "\n"); got != `a\"b\\c\n` {
		t.Fatalf("escapeLabel broken: %q", got)
	}
}
