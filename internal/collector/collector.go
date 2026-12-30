package collector

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/uptriva/ceph-connector/internal/ceph"
	"github.com/uptriva/ceph-connector/internal/config"
	"github.com/uptriva/ceph-connector/internal/model"
)

const inventoryMaxItems = 2000

type Collector struct {
	cfg    *config.Config
	client *ceph.Client

	mu       sync.Mutex
	lastSeen map[string]string
}

func New(cfg *config.Config) *Collector {
	timeout := time.Duration(cfg.Ceph.TimeoutSeconds) * time.Second
	return &Collector{
		cfg:      cfg,
		client:   ceph.NewClient(cfg.Ceph.URL, cfg.Ceph.Username, cfg.Ceph.Password, cfg.Ceph.InsecureSkipVerify, timeout),
		lastSeen: map[string]string{},
	}
}

func (c *Collector) Start(ctx context.Context, out chan<- model.Item) error {
	if _, err := c.client.HealthMinimal(ctx); err != nil {
		return fmt.Errorf("initial ceph api check failed: %w", err)
	}
	log.Printf("ceph api reachable: %s", c.cfg.Ceph.URL)

	type loop struct {
		name    string
		section config.SectionCollect
		run     func(context.Context, chan<- model.Item)
	}
	var loops []loop
	if c.cfg.Collect.Inventory.Enabled {
		loops = append(loops, loop{"inventory", c.cfg.Collect.Inventory, c.runInventory})
	}
	if c.cfg.Collect.Metrics.Enabled {
		loops = append(loops, loop{"metrics", c.cfg.Collect.Metrics, c.runMetrics})
	}
	if c.cfg.Collect.Events.Enabled {
		loops = append(loops, loop{"events", c.cfg.Collect.Events, c.runEvents})
	}
	if len(loops) == 0 {
		return fmt.Errorf("all collectors disabled")
	}
	for _, l := range loops {
		interval := time.Duration(l.section.IntervalSeconds) * time.Second
		if interval < 10*time.Second {
			interval = 10 * time.Second
		}
		go func(run func(context.Context, chan<- model.Item), iv time.Duration) {
			run(ctx, out)
			ticker := time.NewTicker(iv)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					run(ctx, out)
				}
			}
		}(l.run, interval)
		log.Printf("collector %s every %s", l.name, interval)
	}
	return nil
}

func (c *Collector) snapshot() ([]map[string]any, map[string]map[string]any, error) {
	items := []map[string]any{}
	states := map[string]map[string]any{}
	ctx := context.Background()

	health, err := c.client.HealthMinimal(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("health query: %w", err)
	}
	healthStr := strings.ToLower(ceph.Str(health["health"]))
	if healthStr == "" {
		healthStr = "unknown"
	}
	clusterItem := map[string]any{
		"itype": "cluster",
		"name":  "cluster",
		"state": healthStr,
		"fsid":  ceph.Str(health["fsid"]),
	}
	items = append(items, clusterItem)
	states["cluster/cluster"] = clusterItem

	osds, err := c.client.OSDs(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("osd list: %w", err)
	}
	for _, o := range osds {
		name := ceph.Str(o["name"])
		if name == "" {
			name = fmt.Sprintf("osd.%v", o["osd"])
		}
		in := ceph.Num(o["in"])
		up := ceph.Num(o["up"])
		state := "up"
		if up == 0 {
			state = "down"
		} else if in == 0 {
			state = "out"
		}
		item := map[string]any{
			"itype": "osd",
			"name":  name,
			"state": state,
			"host":  ceph.Str(o["host"]),
			"class": ceph.Str(o["device_class"]),
		}
		items = append(items, item)
		states["osd/"+name] = item
		if len(items) >= inventoryMaxItems {
			return items, states, nil
		}
	}

	pools, err := c.client.Pools(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("pool list: %w", err)
	}
	for _, p := range pools {
		name := ceph.Str(p["pool_name"])
		if name == "" {
			continue
		}
		item := map[string]any{
			"itype": "pool",
			"name":  name,
			"state": "ok",
			"size":  p["size"],
			"usage": p["percent_used"],
		}
		items = append(items, item)
		states["pool/"+name] = item
		if len(items) >= inventoryMaxItems {
			return items, states, nil
		}
	}

	mons, err := c.client.Monitor(ctx)
	if err != nil {
		return items, states, nil
	}
	inQuorum := map[string]bool{}
	if quorum, ok := mons["quorum"].([]any); ok {
		for _, q := range quorum {
			if s, ok := q.(string); ok {
				inQuorum[s] = true
			}
		}
	}
	if monmap, ok := mons["monmap"].(map[string]any); ok {
		if arr, ok := monmap["mons"].([]any); ok {
			for _, m := range arr {
				mv, ok := m.(map[string]any)
				if !ok {
					continue
				}
				name := ceph.Str(mv["name"])
				if name == "" {
					continue
				}
				state := "out_of_quorum"
				if inQuorum[name] {
					state = "in_quorum"
				}
				item := map[string]any{
					"itype": "mon",
					"name":  name,
					"state": state,
					"addr":  ceph.Str(mv["public_addr"]),
				}
				items = append(items, item)
				states["mon/"+name] = item
			}
		}
	}
	return items, states, nil
}

func (c *Collector) runInventory(ctx context.Context, out chan<- model.Item) {
	items, _, err := c.snapshot()
	if err != nil {
		log.Printf("inventory: %v", err)
		return
	}
	select {
	case out <- model.InventoryReport{Ts: time.Now().UTC(), Items: items}:
	case <-ctx.Done():
	}
}

func (c *Collector) runMetrics(ctx context.Context, out chan<- model.Item) {
	_, states, err := c.snapshot()
	if err != nil {
		log.Printf("metrics: %v", err)
		return
	}
	now := time.Now().UTC()
	emit := func(name string, labels map[string]string, value float64) {
		select {
		case out <- model.MetricSample{Ts: now, Name: name, Labels: labels, Value: value}:
		case <-ctx.Done():
		}
	}
	for _, item := range states {
		switch ceph.Str(item["itype"]) {
		case "cluster":
			state := ceph.Str(item["state"])
			ok := 0.0
			if state == "health_ok" {
				ok = 1
			}
			emit("ceph_cluster_health_ok", map[string]string{}, ok)
			warn := 0.0
			if state == "health_warn" {
				warn = 1
			}
			emit("ceph_cluster_health_warn", map[string]string{}, warn)
		case "osd":
			labels := map[string]string{"osd": ceph.Str(item["name"]), "host": ceph.Str(item["host"]), "class": ceph.Str(item["class"])}
			up := 0.0
			if ceph.Str(item["state"]) == "up" {
				up = 1
			}
			emit("ceph_osd_up", labels, up)
		case "pool":
			labels := map[string]string{"pool": ceph.Str(item["name"])}
			emit("ceph_pool_percent_used", labels, ceph.Num(item["usage"])*100)
		case "mon":
			labels := map[string]string{"mon": ceph.Str(item["name"])}
			in := 0.0
			if ceph.Str(item["state"]) == "in_quorum" {
				in = 1
			}
			emit("ceph_mon_in_quorum", labels, in)
		}
	}
}

func (c *Collector) runEvents(ctx context.Context, out chan<- model.Item) {
	_, states, err := c.snapshot()
	if err != nil {
		log.Printf("events: %v", err)
		return
	}
	now := time.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.lastSeen) == 0 {
		c.lastSeen = map[string]string{}
		for key, item := range states {
			c.lastSeen[key] = ceph.Str(item["state"])
		}
		return
	}
	emit := func(kind, severity, target, detail string) {
		select {
		case out <- model.Event{Ts: now, Kind: kind, Severity: severity, Target: target, Detail: detail}:
		case <-ctx.Done():
		}
	}
	current := map[string]string{}
	for key, item := range states {
		state := ceph.Str(item["state"])
		current[key] = state
		prev, seen := c.lastSeen[key]
		if seen && prev != state {
			name := ceph.Str(item["name"])
			severity := "info"
			if degraded(state) && !degraded(prev) {
				severity = "warning"
			}
			emit("state_change", severity, key, fmt.Sprintf("%s changed from %s to %s", name, prev, state))
		}
		if !seen {
			emit("discovered", "info", key, fmt.Sprintf("%s %s discovered (%s)", ceph.Str(item["itype"]), ceph.Str(item["name"]), state))
		}
	}
	for key, prev := range c.lastSeen {
		if _, ok := current[key]; !ok {
			severity := "info"
			if !degraded(prev) {
				severity = "warning"
			}
			emit("vanished", severity, key, fmt.Sprintf("%s vanished from inventory (was %s)", key, prev))
		}
	}
	c.lastSeen = current
}

func degraded(state string) bool {
	switch state {
	case "down", "out", "out_of_quorum", "health_warn", "health_err", "unknown", "unreachable":
		return true
	}
	return false
}
