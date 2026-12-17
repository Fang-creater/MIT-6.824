package shardgrp

import (
	"testing"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
)

// Replay committed state-machine commands directly, with a snapshot boundary
// at each possible point of interruption. The lab harness tests the RPC path.
func TestHandoffReplay(t *testing.T) {
	for stop, name := range []string{"before_freeze", "after_freeze", "after_install", "after_delete"} {
		t.Run(name, func(t *testing.T) {
			const key = "k"
			s := shardcfg.Key2Shard(key)
			a, b := &KVServer{gid: shardcfg.Gid1}, &KVServer{gid: shardcfg.Gid1 + 1}
			a.initShards()
			b.initShards()

			check := func(got, want rpc.Err) {
				t.Helper()
				if got != want {
					t.Fatalf("got %v, want %v", got, want)
				}
			}
			assertValue := func(g *KVServer, value string, version rpc.Tversion) {
				t.Helper()
				got := g.doGet(rpc.GetArgs{Key: key}).(rpc.GetReply)
				if got.Err != rpc.OK || got.Value != value || got.Version != version {
					t.Fatalf("read %+v, want %s at version %d", got, value, version)
				}
			}
			check(a.doPut(rpc.PutArgs{Key: key, Value: "first"}).(rpc.PutReply).Err, rpc.OK)
			freeze := func() []byte {
				reply := a.doFreeze(shardrpc.FreezeShardArgs{Shard: s, Num: 8}).(shardrpc.FreezeShardReply)
				check(reply.Err, rpc.OK)
				check(a.doPut(rpc.PutArgs{Key: key, Value: "late", Version: 1}).(rpc.PutReply).Err, rpc.ErrWrongGroup)
				return reply.State
			}
			install := func(state []byte) {
				r := b.doInstall(shardrpc.InstallShardArgs{Shard: s, State: state, Num: 8}).(shardrpc.InstallShardReply)
				check(r.Err, rpc.OK)
			}
			remove := func() {
				r := a.doDelete(shardrpc.DeleteShardArgs{Shard: s, Num: 8}).(shardrpc.DeleteShardReply)
				check(r.Err, rpc.OK)
			}

			var original []byte
			if stop >= 1 {
				original = freeze()
				assertValue(a, "first", 1)
			}
			if stop >= 2 {
				install(original)
			}
			if stop >= 3 {
				remove()
			}
			// Restore into fresh servers. The replay uses only the pending
			// configuration and restored shards, never the old response.
			restart := func(g *KVServer) *KVServer {
				restored := &KVServer{gid: g.gid}
				restored.Restore(g.Snapshot())
				return restored
			}
			a, b = restart(a), restart(b)
			states := [][2]int{
				{ShardServing, ShardNotOwned},
				{ShardFrozen, ShardNotOwned},
				{ShardFrozen, ShardServing},
				{ShardNotOwned, ShardServing},
			}
			got := [2]int{a.shards[s].State, b.shards[s].State}
			if got != states[stop] {
				t.Fatalf("restored shard states %v, want %v", got, states[stop])
			}
			names := map[int]string{ShardServing: "Serving", ShardNotOwned: "Absent", ShardFrozen: "Frozen"}
			t.Logf("restored %s A=%s B=%s", name, names[got[0]], names[got[1]])
			replay := freeze()
			install(replay)
			remove()
			check(a.doGet(rpc.GetArgs{Key: key}).(rpc.GetReply).Err, rpc.ErrWrongGroup)
			assertValue(b, "first", 1)

			// Late copies of the original install must not undo a later write.
			check(b.doPut(rpc.PutArgs{Key: key, Value: "second", Version: 1}).(rpc.PutReply).Err, rpc.OK)
			if stop == 0 {
				original = replay
			}
			install(original)
			assertValue(b, "second", 2)

			// Move the shard back, then deliver the old source deletion.
			back := b.doFreeze(shardrpc.FreezeShardArgs{Shard: s, Num: 9}).(shardrpc.FreezeShardReply)
			check(back.Err, rpc.OK)
			check(a.doInstall(shardrpc.InstallShardArgs{Shard: s, State: back.State, Num: 9}).(shardrpc.InstallShardReply).Err, rpc.OK)
			remove()
			assertValue(a, "second", 2)
			check(b.doPut(rpc.PutArgs{Key: key, Value: "late", Version: 2}).(rpc.PutReply).Err, rpc.ErrWrongGroup)
		})
	}
}
