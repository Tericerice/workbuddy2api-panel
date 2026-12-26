package pool

import (
	"sync"
	"testing"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/cst"
)

func batonSnap(total int64, expireAt time.Time) CreditsSnapshot {
	s := CreditsSnapshot{Remain: total, Total: total}
	if !expireAt.IsZero() {
		s.ExpiryBuckets = append(s.ExpiryBuckets, ExpiryBucket{
			Date: cst.Day(expireAt), ExpireAt: expireAt, Remain: total,
		})
	}
	return s
}

// TestBatonOrdersByEarliestExpiryAndCycles 验证：
// 1. 按最早到期时间升序排（不限 7 天窗口），无到期信息的排在最后，同级按 UID 升序。
// 2. 跑满 rotate_every_credits 后进入下一棒，不会死钉在最早到期号上。
// 3. 全部健康号轮完一圈后清空 visited 自动开启下一圈（不停号、不拒单）。
func TestBatonOrdersByEarliestExpiryAndCycles(t *testing.T) {
	withNoPickGap(t)
	now := time.Now()
	d2 := now.Add(48 * time.Hour)
	d12 := now.Add(12 * 24 * time.Hour) // 超过 7 天仍应排在无到期信息号之前

	p := New("")
	for _, uid := range []string{"u_none", "u_d12", "u_d2", "u_d12_b"} {
		p.Add(&auth.Auth{UID: uid})
	}
	p.SetCreditsSnapshot("u_none", batonSnap(5000, time.Time{}))
	p.SetCreditsSnapshot("u_d12", batonSnap(1000, d12))
	p.SetCreditsSnapshot("u_d12_b", batonSnap(1000, d12))
	p.SetCreditsSnapshot("u_d2", batonSnap(1000, d2))
	p.SetSingleAccountRotation(true, 100)

	want := []string{"u_d2", "u_d12", "u_d12_b", "u_none", "u_d2", "u_d12"}
	for i, w := range want {
		got := p.PickExcludingForRealm(nil, "m1", "cn")
		if got == nil || got.UID != w {
			t.Fatalf("round %d: got %v want %s", i, got, w)
		}
		// 尚未达到步长时仍保持在同一个号
		p.NoteModelCost(got.UID, "m1", 40, 1000)
		again := p.PickExcludingForRealm(nil, "m1", "cn")
		if again == nil || again.UID != w {
			t.Fatalf("round %d (mid-turn): got %v want %s", i, again, w)
		}
		// 补足到 100 触发换棒（当前 inFlight=0，下一 pick 立即切到下一棒）
		p.NoteModelCost(got.UID, "m1", 60, 1000)
	}
}

// TestBatonSingleAccountConcurrencyAndZeroOverlapDrain 验证：
// 1. 单号内部支持多并发（max_in_flight=3）。
// 2. 满载时绝不溢出到第二个号，且 SlotWaitForRealm 返回 true。
// 3. 跑满步长且 inFlight>0 时进入 draining：拒绝新单与 Acquire 第二个号，
//    等全部在途 Release 归零后，立即切到下一个号（严格零重叠）。
func TestBatonSingleAccountConcurrencyAndZeroOverlapDrain(t *testing.T) {
	withNoPickGap(t)
	now := time.Now()
	p := New("")
	p.Add(&auth.Auth{UID: "a"})
	p.Add(&auth.Auth{UID: "b"})
	p.SetCreditsSnapshot("a", batonSnap(1000, now.Add(24*time.Hour)))
	p.SetCreditsSnapshot("b", batonSnap(1000, now.Add(48*time.Hour)))
	p.SetMaxInFlight(3)
	p.SetSingleAccountRotation(true, 100)

	// 同一活跃号 a 可连拿 3 个并发名额
	for i := 0; i < 3; i++ {
		got := p.PickExcludingForRealm(nil, "m1", "cn")
		if got == nil || got.UID != "a" {
			t.Fatalf("slot %d: got %v want a", i, got)
		}
		if !p.Acquire(got.UID) {
			t.Fatalf("slot %d: Acquire(a) failed", i)
		}
	}
	// b 不得并发占坑
	if p.Acquire("b") {
		t.Fatal("Acquire(b) must fail while a is active")
	}
	// a 已满载：不溢出到 b，返回 nil 且 SlotWaitForRealm=true
	if got := p.PickExcludingForRealm(nil, "m1", "cn"); got != nil {
		t.Fatalf("full active account must not spill to %s", got.UID)
	}
	if !p.SlotWaitForRealm("m1", "cn") {
		t.Fatal("SlotWaitForRealm should be true when active account is full")
	}

	// 释放 1 个，但此时跑满 100 分触发 draining
	p.NoteModelCost("a", "m1", 100, 1000)
	p.Release("a")
	if got := p.PickExcludingForRealm(nil, "m1", "cn"); got != nil {
		t.Fatalf("draining account must block new pick until inFlight==0, got %s", got.UID)
	}
	if !p.SlotWaitForRealm("m1", "cn") {
		t.Fatal("SlotWaitForRealm should be true while draining")
	}
	if p.Acquire("a") || p.Acquire("b") {
		t.Fatal("no account may acquire while draining")
	}

	// 再释放 1 个（inFlight=1），仍须等待
	p.Release("a")
	if got := p.PickExcludingForRealm(nil, "m1", "cn"); got != nil {
		t.Fatalf("still draining with inFlight=1, got %s", got.UID)
	}
	// 归零后立即切换到 b
	p.Release("a")
	if p.SlotWaitForRealm("m1", "cn") {
		t.Fatal("SlotWaitForRealm should be false when idle")
	}
	got := p.PickExcludingForRealm(nil, "m1", "cn")
	if got == nil || got.UID != "b" {
		t.Fatalf("after drain, got %v want b", got)
	}
	if !p.Acquire("b") {
		t.Fatal("Acquire(b) should succeed after drain")
	}
	p.Release("b")
}

// TestBatonStickyAndCoolingObeyExclusivity 验证粘性路径服从 baton 与冷却跳过。
func TestBatonStickyAndCoolingObeyExclusivity(t *testing.T) {
	withNoPickGap(t)
	now := time.Now()
	p := New("")
	p.Add(&auth.Auth{UID: "a"})
	p.Add(&auth.Auth{UID: "b"})
	p.SetCreditsSnapshot("a", batonSnap(1000, now.Add(24*time.Hour)))
	p.SetCreditsSnapshot("b", batonSnap(1000, now.Add(48*time.Hour)))
	p.SetSingleAccountRotation(true, 100)

	// 冷启动尚未选出活跃号：粘性返回 nil，由 Pick 决定最早到期的 a
	if p.PickByUIDForModel("b", "m1") != nil {
		t.Fatal("cold start sticky on b must return nil")
	}
	got := p.PickExcludingForRealm(nil, "m1", "cn")
	if got == nil || got.UID != "a" {
		t.Fatalf("got %v want a", got)
	}
	// 当前活跃是 a：a 的粘性可用，b 的粘性不可用
	if p.PickByUIDForModel("a", "m1") == nil {
		t.Fatal("sticky on active a should succeed")
	}
	if p.PickByUIDForModel("b", "m1") != nil {
		t.Fatal("sticky on inactive b must return nil")
	}
	// a 冷却后自动切到 b
	p.Disable("a", "test")
	got = p.PickExcludingForRealm(nil, "m1", "cn")
	if got == nil || got.UID != "b" {
		t.Fatalf("after disabling a, got %v want b", got)
	}
	// b 跑满 100 触发 draining（即使 inFlight=0），粘性应让位给换棒
	p.NoteModelCost("b", "m1", 100, 1000)
	if p.PickByUIDForModel("b", "m1") != nil {
		t.Fatal("draining baton must reject sticky reuse")
	}
}

// TestBatonConcurrentInvariant 并发压测：任何时刻同一 realm 内同时在途的不同账号数不得超过 1。
func TestBatonConcurrentInvariant(t *testing.T) {
	withNoPickGap(t)
	now := time.Now()
	p := New("")
	for i, uid := range []string{"a", "b", "c", "d"} {
		p.Add(&auth.Auth{UID: uid})
		p.SetCreditsSnapshot(uid, batonSnap(10000, now.Add(time.Duration(i+1)*24*time.Hour)))
	}
	p.SetMaxInFlight(3)
	p.SetSingleAccountRotation(true, 50)

	var mu sync.Mutex
	active := map[string]int{}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				acct := p.PickExcludingForRealm(nil, "m1", "cn")
				if acct == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				if !p.Acquire(acct.UID) {
					continue
				}
				mu.Lock()
				active[acct.UID]++
				if len(active) > 1 {
					mu.Unlock()
					p.Release(acct.UID)
					t.Errorf("concurrent cross-account overlap detected: %v", active)
					return
				}
				mu.Unlock()

				time.Sleep(time.Millisecond)
				p.NoteModelCost(acct.UID, "m1", 20, 500)

				mu.Lock()
				active[acct.UID]--
				if active[acct.UID] == 0 {
					delete(active, acct.UID)
				}
				mu.Unlock()
				p.Release(acct.UID)
			}
		}()
	}
	wg.Wait()
}
