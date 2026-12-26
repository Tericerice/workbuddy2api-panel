// baton.go 单号独占 + 最早到期优先的积分步长轮替（pool.single_account_exclusive / pool.rotate_every_credits）。
//
// 语义：
//  1. 同一时刻、同一 realm 内最多只有 1 个活跃账号（严格零重叠）；该活跃账号内部仍按
//     max_in_flight 支持多并发，满载时等待当前号释放名额，绝不溢出到第二个账号。
//  2. rotate_every_credits 是软性的「换棒步长」而不是硬停号上限：累计实扣达到步长后
//     进入 draining，停止派发新请求，等待当前号在途归零后再切到下一棒；全部健康号
//     轮完一圈自动清空 visited 进入下一圈，永远不停号、不拒单。
//  3. 下一棒排序：有有效到期时间 > 无到期时间；最早到期时间升序（不限 7 天窗口）；
//     同到期时间 / 均无到期时间时按 UID 升序（确定性轮转，不看随机权重）。
package pool

import (
	"log"
	"sort"
	"time"

	"github.com/misakano7545/workbuddy2api-panel/internal/auth"
	"github.com/misakano7545/workbuddy2api-panel/internal/logfmt"
)

type batonState struct {
	activeUID string
	turnSpent float64
	draining  bool
	visited   map[string]bool
}

// SetSingleAccountRotation 配置单号独占与定量积分轮替步长（热生效）。
// exclusive=false 时关闭独占模式并清空运行态 baton；rotateEveryCredits<=0 表示仅独占不按积分换棒。
func (p *Pool) SetSingleAccountRotation(exclusive bool, rotateEveryCredits float64) {
	if rotateEveryCredits < 0 {
		rotateEveryCredits = 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.singleAccountExclusive = exclusive
	p.rotateEveryCredits = rotateEveryCredits
	if !exclusive {
		p.batons = nil
	}
}

// SingleAccountExclusive 报告当前是否启用了单号独占模式。
func (p *Pool) SingleAccountExclusive() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.singleAccountExclusive
}

// RotateEveryCredits 返回当前积分轮替步长（0 = 不按积分换棒）。
func (p *Pool) RotateEveryCredits() float64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.rotateEveryCredits
}

func (p *Pool) batonLocked(realm string) *batonState {
	if p.batons == nil {
		p.batons = make(map[string]*batonState)
	}
	st, ok := p.batons[realm]
	if !ok {
		st = &batonState{visited: make(map[string]bool)}
		p.batons[realm] = st
	} else if st.visited == nil {
		st.visited = make(map[string]bool)
	}
	return st
}

// earliestExpiryAt 返回账号当前仍有效的最早到期时刻（不限 7 天窗口）。
// 优先读 expiryBuckets（与 FEFO 扣减同口径）；无 buckets 时回落 creditsEarliest* 字段。
func earliestExpiryAt(e *entry, now time.Time) (time.Time, bool) {
	if len(e.expiryBuckets) > 0 {
		var best time.Time
		for _, b := range e.expiryBuckets {
			if b.Remain <= 0 || !b.ExpireAt.After(now) {
				continue
			}
			if best.IsZero() || b.ExpireAt.Before(best) {
				best = b.ExpireAt
			}
		}
		if !best.IsZero() {
			return best, true
		}
		return time.Time{}, false
	}
	if e.creditsEarliestRemaining > 0 && e.creditsEarliestExpiry.After(now) {
		return e.creditsEarliestExpiry, true
	}
	return time.Time{}, false
}

// sortByEarliestExpiry 按 (有到期时间优先, 最早到期时刻升序, UID 升序) 稳定排序。
func sortByEarliestExpiry(cands []*entry, now time.Time) {
	sort.SliceStable(cands, func(i, j int) bool {
		atI, okI := earliestExpiryAt(cands[i], now)
		atJ, okJ := earliestExpiryAt(cands[j], now)
		if okI != okJ {
			return okI // 有到期信息的排在前面
		}
		if okI && !atI.Equal(atJ) {
			return atI.Before(atJ) // 越早到期越靠前
		}
		return cands[i].a.UID < cands[j].a.UID
	})
}

// realmBusyUIDLocked 返回本域当前仍有在途请求的账号 UID（"" = 全域空闲）。
// realm=="" 表示跨全池检查。
func (p *Pool) realmBusyUIDLocked(realm string) string {
	for uid, e := range p.byUID {
		if realm != "" && e.a.Realm() != realm {
			continue
		}
		if e.inFlight.Load() > 0 {
			return uid
		}
	}
	return ""
}

// pickBatonLocked 在 single_account_exclusive 模式下选出当前唯一允许接单的账号。
// 调用方必须持有 p.mu.Lock()。
func (p *Pool) pickBatonLocked(tried map[string]bool, reqModel, realm string, cost float64, now time.Time) *auth.Auth {
	st := p.batonLocked(realm)
	realmOK := func(e *entry) bool { return realm == "" || e.a.Realm() == realm }
	floorBlocked := func(e *entry) bool { return p.floorBlockedForRealmModel(e, reqModel, realm, now) }

	// eligibleIgnoringInFlight 判定某个号除在途名额外是否可接本次请求（健康/保留线/保底/独占模型/每日上限）。
	eligibleIgnoringInFlight := func(e *entry) bool {
		if !realmOK(e) {
			return false
		}
		if p.reserveBlocked(e, p.modelFreeOf(e, reqModel), false) {
			return false
		}
		if p.dailyCapped(e, now) {
			return false
		}
		if reqModel != "" {
			if !e.healthyForModel(now, reqModel) {
				return false
			}
		} else if !e.healthy(now) {
			return false
		}
		if floorBlocked(e) {
			return false
		}
		if p.mediaReserveBlocked(e, reqModel, cost) {
			return false
		}
		return true
	}

	// 惰性清理过期模型冷却/成本记录，并收集常规候选与 exclusiveHeld 兜底候选。
	var cands []*entry
	var exclusiveHeld []*entry
	for _, e := range p.byUID {
		if !realmOK(e) {
			continue
		}
		e.pruneExpiredModelCooldowns(now)
		e.pruneExpiredModelCosts(now)
		if !eligibleIgnoringInFlight(e) {
			continue
		}
		if p.exclusiveBlockedForRealmModel(e, reqModel, realm) {
			exclusiveHeld = append(exclusiveHeld, e)
			continue
		}
		cands = append(cands, e)
	}
	if len(cands) == 0 && len(exclusiveHeld) > 0 {
		cands = exclusiveHeld
	}
	cands = p.prioritizeLocked(cands)

	// helper：在 cands 中排除 tried。
	candByUID := func(uid string) *entry {
		for _, e := range cands {
			if e.a.UID == uid {
				return e
			}
		}
		return nil
	}

	// 1. 检查本域是否仍有在途请求。只要有任意账号 inFlight > 0，就绝不切到另一个账号！
	if busyUID := p.realmBusyUIDLocked(realm); busyUID != "" {
		// 对齐 activeUID（例如外部测试直接调了 Acquire(uid) 而没经过 Pick）。
		if st.activeUID == "" {
			st.activeUID = busyUID
		}
		if st.activeUID != busyUID {
			return nil // 另一个号正在收尾，等待归零
		}
		if st.draining {
			return nil // 正在 drain 等归零后切换
		}
		if tried != nil && tried[busyUID] {
			return nil // 本请求已在当前活跃号失败，但在途未归零前绝不跨号并发
		}
		e := candByUID(busyUID)
		if e == nil {
			// 当前活跃号已不适合接新单（冷却/禁用/停牌等），但还有在途请求：进入 draining 等待收尾。
			st.draining = true
			return nil
		}
		if p.inFlightFull(e) {
			return nil // 单号在途已满：等待它释放名额，绝不溢出到第二个号
		}
		e.lastUsed = now
		p.pickSeq++
		e.usedSeq = p.pickSeq
		return e.a
	}

	// 2. 全域当前无在途请求：可以安全保持当前号，或零重叠切换下一棒。
	if st.activeUID != "" && !st.draining && (tried == nil || !tried[st.activeUID]) {
		if e := candByUID(st.activeUID); e != nil {
			if p.inFlightFull(e) {
				return nil
			}
			e.lastUsed = now
			p.pickSeq++
			e.usedSeq = p.pickSeq
			return e.a
		}
	}

	// 需要推进接力棒：如果上一棒是正常跑满 draining 收尾，记入 visited。
	if st.activeUID != "" && st.draining {
		st.visited[st.activeUID] = true
		st.turnSpent = 0
		st.draining = false
	}

	// 从可用候选中过滤 tried。
	var avail []*entry
	for _, e := range cands {
		if tried != nil && tried[e.a.UID] {
			continue
		}
		if p.inFlightFull(e) {
			continue
		}
		avail = append(avail, e)
	}
	if len(avail) == 0 {
		return nil
	}

	// 优先选本轮尚未轮到的账号；若所有可用号都已轮过一圈，清空 visited 进入下一圈（永不停号）。
	var unvisited []*entry
	for _, e := range avail {
		if !st.visited[e.a.UID] {
			unvisited = append(unvisited, e)
		}
	}
	poolCands := unvisited
	if len(poolCands) == 0 {
		clear(st.visited)
		poolCands = avail
	}

	sortByEarliestExpiry(poolCands, now)
	selected := poolCands[0]
	prev := st.activeUID
	st.activeUID = selected.a.UID
	st.turnSpent = 0
	st.draining = false
	if prev != "" && prev != selected.a.UID {
		log.Printf("[pool] baton switched realm=%q %s -> %s",
			realm, prev, logfmt.Label(selected.a.UID, selected.a.Nickname))
	}
	selected.lastUsed = now
	p.pickSeq++
	selected.usedSeq = p.pickSeq
	return selected.a
}

// noteBatonSpendLocked 把本次实扣记入活跃账号的本轮积分；达到 rotate_every_credits 后进入 draining。
// 调用方持有 p.mu.Lock()。
func (p *Pool) noteBatonSpendLocked(e *entry, credit float64) {
	if !p.singleAccountExclusive || p.rotateEveryCredits <= 0 || credit <= 0 {
		return
	}
	uid := e.a.UID
	keys := []string{e.a.Realm()}
	if _, ok := p.batons[""]; ok {
		keys = append(keys, "")
	}
	for _, realm := range keys {
		st, ok := p.batons[realm]
		if !ok || st.activeUID != uid {
			continue
		}
		st.turnSpent += credit
		if !st.draining && st.turnSpent >= p.rotateEveryCredits {
			st.draining = true
			log.Printf("[pool] baton rotate scheduled realm=%q acct=%s turn_spent=%.2f >= %.2f (in_flight=%d)",
				realm, logfmt.Label(uid, e.a.Nickname), st.turnSpent, p.rotateEveryCredits, e.inFlight.Load())
		}
	}
}

// batonAllowsStickyLocked 判断粘性命中号在独占模式下是否仍允许直接复用。
// 调用方持有 p.mu.Lock()。
func (p *Pool) batonAllowsStickyLocked(e *entry) bool {
	realm := e.a.Realm()
	st, ok := p.batons[realm]
	if !ok || st.activeUID == "" {
		return false // 尚未选出本轮活跃号，交给 pickBatonLocked 按最早到期选取
	}
	if st.activeUID != e.a.UID || st.draining {
		return false
	}
	if busyUID := p.realmBusyUIDLocked(realm); busyUID != "" && busyUID != e.a.UID {
		return false
	}
	return true
}

// batonAcquireLocked 在单号独占模式下原子占坑：确保同一 realm 绝不同时有 2 个号在途。
// 调用方持有 p.mu.Lock()。
func (p *Pool) batonAcquireLocked(e *entry) bool {
	realm := e.a.Realm()
	// 同时检查本域 baton 与可能存在的全域 baton（key ""）。
	if st, ok := p.batons[""]; ok {
		if (st.activeUID != "" && st.activeUID != e.a.UID) || st.draining {
			return false
		}
		if busyUID := p.realmBusyUIDLocked(""); busyUID != "" && busyUID != e.a.UID {
			return false
		}
	}
	st := p.batonLocked(realm)
	if st.activeUID != "" && st.activeUID != e.a.UID {
		return false
	}
	if st.draining {
		return false
	}
	if busyUID := p.realmBusyUIDLocked(realm); busyUID != "" && busyUID != e.a.UID {
		return false
	}
	limit := p.inFlightLimit(e)
	if limit > 0 && e.inFlight.Load() >= int64(limit) {
		return false
	}
	if st.activeUID == "" {
		st.activeUID = e.a.UID
	}
	e.inFlight.Add(1)
	return true
}

// batonSlotWaitLocked 在单号独占模式下判断是否只是在等活跃号释放名额或 drain 归零。
// 调用方持有 p.mu.RLock()。
func (p *Pool) batonSlotWaitLocked(model, realm string, now time.Time) bool {
	busyUID := p.realmBusyUIDLocked(realm)
	if busyUID == "" {
		return false
	}
	if st, ok := p.batons[realm]; ok && st.draining {
		return true // 正在等待旧号在途收尾以零重叠切换
	}
	e, ok := p.byUID[busyUID]
	if !ok {
		return false
	}
	if !e.healthyForModel(now, model) {
		return true // 旧号刚进入冷却但仍有在途请求，等它收尾后再切下一个号
	}
	if p.dailyCapped(e, now) {
		return true
	}
	if p.reserveBlocked(e, p.modelFreeOf(e, model), false) {
		return true
	}
	return p.inFlightFull(e)
}
