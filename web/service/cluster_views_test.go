package service

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/web/ui"
)

func TestClusterManagementViewsRenderWithEscapedNodeNames(t *testing.T) {
	root, err := filepath.Abs("../views")
	if err != nil {
		t.Fatal(err)
	}
	ui.SetRoot(root)
	for _, enabled := range []bool{false, true} {
		data := managementPageData(nil, PageBuildInput{Config: &servercfg.Snapshot{}, IsAdmin: true})
		data["cluster_enabled"] = enabled
		data["cluster_node"] = "a"
		data["cluster_nodes"] = []cluster.Node{{ID: "b", Name: "<unsafe>"}}
		data["t"] = &file.Tunnel{Id: 1, Node: "a", Revision: 12, Flow: &file.Flow{}, Target: &file.Target{}, Client: &file.Client{Id: 1}}
		data["h"] = &file.Host{Id: 1, Node: "a", Revision: 12, Flow: &file.Flow{}, Target: &file.Target{}, Client: &file.Client{Id: 1}}
		data["c"] = &file.Client{Id: 1, Node: "a", Revision: 12, Cnf: &file.Config{}, Flow: &file.Flow{}}
		data["globalRevision"] = int64(12)
		data["globalRateLimit"] = 0
		data["globalMaxConn"] = 0
		data["globalNowConn"] = 0
		data["globalIpListPriority"] = 0
		data["type"] = "tcp"
		data["client_id"] = "1"
		data["auth"] = ""
		data["name"] = "cluster test"
		for _, view := range []string{"client/add.html", "client/edit.html", "client/list.html", "index/add.html", "index/edit.html", "index/list.html", "index/hadd.html", "index/hedit.html", "index/hlist.html", "global/index.html", "global/database.html"} {
			html, err := ui.RenderToString(&ui.Page{Template: view, Layout: "public/layout.html", Data: data})
			if err != nil {
				t.Fatalf("%s cluster=%v: %v", view, enabled, err)
			}
			if strings.Contains(html, ">b · <unsafe>") {
				t.Fatal("node display name was not escaped")
			}
			if enabled && strings.Contains(view, "add.html") && !strings.Contains(html, `name="node"`) {
				t.Fatalf("%s missing node selector", view)
			}
			isEdit := strings.Contains(view, "edit.html") || view == "global/index.html"
			if enabled && isEdit && !strings.Contains(html, `name="expected_revision" value="12"`) {
				t.Fatalf("%s lost browser revision", view)
			}
			if !enabled && strings.Contains(html, `name="expected_revision"`) {
				t.Fatalf("%s exposed cluster revisions in file mode", view)
			}
			if !enabled && strings.Contains(html, `name="node"`) {
				t.Fatalf("%s exposed cluster controls in file mode", view)
			}
		}
	}
}
