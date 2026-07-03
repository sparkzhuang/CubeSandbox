// Copyright (c) 2024 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

package scheduler

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/config"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/node"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/scheduler/selctx"
	sfilter "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/selector/filter"
)

func init() {
	mydir, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	if os.Getenv("CUBE_MASTER_CONFIG_PATH") == "" {
		os.Setenv("CUBE_MASTER_CONFIG_PATH", filepath.Clean(filepath.Join(mydir, "../../conf.yaml")))
	}
	if _, err := config.Init(); err != nil {
		panic(err)
	}
}

func TestShouldSkipBackoffForTemplate(t *testing.T) {
	origFilters := scheduler.filter
	defer func() {
		scheduler.filter = origFilters
	}()

	tests := []struct {
		name    string
		ctx     *selctx.SelectorCtx
		filters []sfilter.Selector
		want    bool
	}{
		{
			name: "nil selector context",
			ctx:  nil,
			filters: []sfilter.Selector{
				sfilter.NewTemplateLocalityFilter(),
			},
			want: false,
		},
		{
			name: "request without template",
			ctx: &selctx.SelectorCtx{
				ReqRes: &selctx.RequestResource{},
			},
			filters: []sfilter.Selector{
				sfilter.NewTemplateLocalityFilter(),
			},
			want: false,
		},
		{
			name: "request with template but filter disabled",
			ctx: &selctx.SelectorCtx{
				ReqRes: &selctx.RequestResource{TemplateID: "tpl-1"},
			},
			filters: nil,
			want:    false,
		},
		{
			name: "request with template and filter enabled",
			ctx: &selctx.SelectorCtx{
				ReqRes: &selctx.RequestResource{TemplateID: "tpl-1"},
			},
			filters: []sfilter.Selector{
				sfilter.NewTemplateLocalityFilter(),
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheduler.filter = tt.filters
			if got := shouldSkipBackoffForTemplate(tt.ctx); got != tt.want {
				t.Fatalf("shouldSkipBackoffForTemplate() = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakePreFilter struct {
	nodes node.NodeList
}

func (f *fakePreFilter) ID() string { return "test-fake-prefilter" }

func (f *fakePreFilter) Select(_ *selctx.SelectorCtx) (node.NodeList, error) {
	return f.nodes, nil
}

// TestSelectSpreadsEvenlyWhenScoreUnconfigured reproduces issue #573: when
// scheduler.score is unconfigured, placement must spread across all healthy
// filtered nodes instead of deterministically piling onto the first one.
func TestSelectSpreadsEvenlyWhenScoreUnconfigured(t *testing.T) {
	// The shipped conf.yaml sets priority_select_num: 1 and no score block, which
	// is exactly the degenerate configuration. Guard the precondition.
	if config.GetConfig() == nil || config.GetConfig().Scheduler == nil {
		t.Skip("scheduler config not initialized")
	}
	if got := config.GetConfig().Scheduler.PrioritySelectNum; got != 1 {
		t.Fatalf("test expects shipped priority_select_num=1, got %d", got)
	}

	// Drive Select through a stubbed prefilter (returns N nodes) with no filters
	// and, critically, no scorers -- mirroring an unconfigured scheduler.score.
	origPre, origFilter, origScore := scheduler.preSelector, scheduler.filter, scheduler.score
	defer func() {
		scheduler.preSelector, scheduler.filter, scheduler.score = origPre, origFilter, origScore
	}()

	const nodeNum = 10
	nodes := make(node.NodeList, 0, nodeNum)
	for i := 0; i < nodeNum; i++ {
		nodes = append(nodes, &node.Node{
			InsID: fmt.Sprintf("node-%02d", i),
			IP:    fmt.Sprintf("10.0.0.%d", i+1),
		})
	}
	scheduler.preSelector = &fakePreFilter{nodes: nodes}
	scheduler.filter = nil
	scheduler.score = nil

	const total = 20000
	counts := make(map[string]int, nodeNum)
	var mu sync.Mutex
	var wg sync.WaitGroup
	workers := 8
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make(map[string]int, nodeNum)
			for i := 0; i < total/workers; i++ {
				sctx := selctx.New("")
				sctx.Ctx = context.Background()
				n, err := Select(sctx)
				if err != nil {
					t.Errorf("Select returned error: %v", err)
					return
				}
				if n == nil {
					t.Errorf("Select returned nil node")
					return
				}
				local[n.InsID]++
			}
			mu.Lock()
			for k, v := range local {
				counts[k] += v
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	// Every healthy node must receive placements. Under the bug only node-00
	// (first by NodeID order) is ever selected, so this fails the buggy build.
	if len(counts) != nodeNum {
		t.Fatalf("expected placements across all %d nodes, got %d: %v", nodeNum, len(counts), counts)
	}

	// Even spread: no node may dominate. Expected share ~1/nodeNum = 10%; cap well
	// below the buggy 100% and well above statistical noise.
	var maxShare float64
	for i := 0; i < nodeNum; i++ {
		id := fmt.Sprintf("node-%02d", i)
		c := counts[id]
		share := float64(c) / float64(total)
		t.Logf("node %s: %d (%.2f%%)", id, c, share*100)
		if share > maxShare {
			maxShare = share
		}
	}
	if maxShare > 0.25 {
		t.Fatalf("dominant node share %.2f%% exceeds 25%% even-spread ceiling (bug #573)", maxShare*100)
	}
}
