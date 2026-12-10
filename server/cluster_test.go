package server

import (
 "testing"
 "github.com/djylb/nps/lib/file"
)

func TestClusterResetFlowAffectsOnlyRequestedNode(t *testing.T) {
 db:=&file.JsonDb{}
 c:=&file.Client{Id:1,Flow:&file.Flow{InletFlow:11}};db.Clients.Store(1,c)
 local:=&file.Tunnel{Id:2,Node:"a",Client:c,Flow:&file.Flow{InletFlow:22}}
 foreign:=&file.Tunnel{Id:3,Node:"b",Client:c,Flow:&file.Flow{InletFlow:33}}
 db.Tasks.Store(2,local);db.Tasks.Store(3,foreign)
 if err:=resetClusterFlow(db,"a","tasks",3);err==nil{t.Fatal("foreign resource reset accepted")}
 if foreign.Flow.Values().InletFlow!=33{t.Fatal("foreign node counter changed")}
 if err:=resetClusterFlow(db,"a","clients",1);err!=nil{t.Fatal(err)}
 if c.Flow.Values().InletFlow!=0||local.Flow.Values().InletFlow!=0{t.Fatal("local client flow not reset")}
 if foreign.Flow.Values().InletFlow!=33{t.Fatal("client reset changed another node's resource")}
}
