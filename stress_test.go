package multicast_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elojah/multicast"
	"github.com/elojah/multicast/holder"
	"github.com/elojah/multicast/message"
	"github.com/elojah/multicast/subscriber"
)

const (
	stressRounds     = 10
	stressPublishers = 4
	stressChurners   = 4
	// stressOps is how many Publish or PublishBatch calls each publisher makes, and subscriptions each churner
	// starts or ends, per round.
	stressOps = 200
	// stressBatch bounds the values of a PublishBatch, and of a holder.NewBatch's batches.
	stressBatch = 3
	// stressLive bounds each churner's live subscriptions.
	stressLive = 8
	// stressTimeout bounds the timeouts and the pauses in handle, so that some messages time out or are dropped.
	stressTimeout = 500 * time.Microsecond
	// handle fails for every multiple of stressFailEvery, and the batch handler for every batch holding one.
	stressFailEvery = 7
	// stressReplay bounds what a subscriber replays: negative numbers, from -1 down.
	stressReplay = 8
	// stressLabel is the pprof label every goroutine of a round carries, the library's included.
	stressLabel = "multicast_stress"
)

var (
	errAfterShutdown = errors.New("handled or reported once Shutdown had returned")
	errAfterDone     = errors.New("handled once done had the ID")
	errReplayLate    = errors.New("replayed after a published message")
	errEvictClosed   = errors.New("evict got a *subscriber.ClosedError")
	errHeldDue       = errors.New("held while a message held was due")
)

// stressLabels is the last round's label, so that each round's differs, -count included.
var stressLabels atomic.Uint64

// TestStress interleaves every method at random from several goroutines, in real time so that timeouts race sends, over
// rounds with a Group each. It checks that nothing panics, every goroutine returns once closed, no subscriber
// gets a message twice, a subscriber gets every message published while subscribed and none outside, batched or not,
// its replay comes first, Stats add up once idle, done gets the ID once after handle's last call, and nothing is
// handled, reported or sent on done after Shutdown.
func TestStress(t *testing.T) {
	t.Parallel()
	if runtime.Compiler == "tinygo" {
		t.Skip("TinyGo has no goroutine profile, which waitGoroutines reads")
	}

	for round := range stressRounds {
		// Half the rounds close mid-run. The others shut down once the publishers and churners are done: half once
		// idle, after checking Stats, half at once.
		closeEarly, quiet := round%2 == 1, round%4 == 0
		runStress(t, closeEarly, quiet)
		if t.Failed() {
			t.Fatalf("round %d failed, closing early: %t, quiet: %t", round, closeEarly, quiet)
		}
	}
}

// runStress runs one round, then checks it once every goroutine it started has returned.
func runStress(t *testing.T, closeEarly, quiet bool) {
	t.Helper()
	s := &stress{g: newGroup[int](t), closeEarly: closeEarly, quiet: quiet, label: strconv.FormatUint(stressLabels.Add(1), 10)}
	// Every goroutine f starts carries the label, and so do theirs, the library's included.
	pprof.Do(t.Context(), pprof.Labels(stressLabel, s.label), func(ctx context.Context) { s.run(ctx, t) })
	s.waitGoroutines(t)
	// Only now, so that cancelling cannot end a SubscribeSeq loop that Close failed to end.
	for _, sub := range s.subs {
		sub.cancel()
	}
	s.check(t)
}

// stress is one round of TestStress.
type stress struct {
	g          *multicast.Group[int]
	closeEarly bool
	// quiet makes run check Stats once idle, before shutting down, unless closeEarly.
	quiet bool
	// label is the value of stressLabel for the round's goroutines.
	label string

	// clock orders what the goroutines do: its atomics are sequentially consistent, so a tick taken after another
	// happened after it.
	clock atomic.Int64
	// next is the last number published.
	next atomic.Int64
	// closing and closed are the ticks before the first Close and after it returned, 0 until then.
	closing, closed atomic.Int64
	// shut is set once Shutdown has returned, after which no subscriber may get anything.
	shut atomic.Bool

	// loops are the SubscribeSeq loops.
	loops sync.WaitGroup

	mu        sync.Mutex
	publishes []stressPublish
	subs      []*stressSub
}

// stressPublish is the Publish of number, between the ticks start and end.
type stressPublish struct {
	number     int
	start, end int64
}

// stressSub is a subscription, with everything its handle or loop body and its error handler got.
type stressSub struct {
	id     uint64
	seq    bool
	cancel context.CancelFunc
	// evictOn says what its subscriber.WithEvict picks, "" for none.
	evictOn string
	// shut is the round's stress.shut.
	shut *atomic.Bool

	// subscribing and subscribed are the ticks before Subscribe or SubscribeSeq and after it returned.
	subscribing, subscribed int64
	// leaving is the earliest tick before something removed the subscriber, and gone the earliest after an Unsubscribe
	// that did. 0 until then.
	leaving, gone atomic.Int64
	// leave makes handle unsubscribe itself, or the loop body break, on the next message.
	leave atomic.Bool
	// notFound is set once an Unsubscribe found no subscriber before Close, which only an eviction explains.
	notFound atomic.Bool
	// done gets the ID once the subscriber is done (subscriber.WithDone). Room for two, so that a second send would show.
	done chan uint64
	// doneAtShut is how many it held when Shutdown returned.
	doneAtShut int

	mu     sync.Mutex
	got    map[int]stressOutcome
	failed map[int]bool
	// evicted are the messages whose loss evicted the subscriber, several for a batch, and evictions how many said so.
	evicted   []int
	evictions int
	// fails holds whether handle, the loop body or the batch handler failed for each number it got, and batches counts
	// the batch handler's calls.
	fails   map[int]bool
	batches uint64
	// replay is how many numbers the subscriber replays, and yielded those yield returned true for.
	replay  int
	yielded []int
	// live is set once handle got a published message, after which it may not get a replayed one.
	live bool
	// twice holds the numbers the subscriber got again, or that handle failed for again.
	twice      []int
	unexpected []error
}

// stressOutcome is what became of a message a subscriber got.
type stressOutcome int

const (
	stressHandled stressOutcome = iota
	stressClosed
	stressTimedOut
	stressDropped
)

// run starts the publishers and churners, checks Stats once they are done if quiet and not closed early, then shuts
// down.
func (s *stress) run(ctx context.Context, t *testing.T) {
	t.Helper()
	var workers sync.WaitGroup
	start := make(chan struct{})
	for range stressPublishers {
		workers.Go(func() {
			<-start
			s.publisher(ctx, t)
		})
	}
	for i := range stressChurners {
		closeAt := -1
		if i == 0 && s.closeEarly {
			closeAt = randN(stressOps)
		}
		workers.Go(func() {
			<-start
			s.churn(ctx, t, closeAt)
		})
	}
	close(start)
	s.wait(t, &workers, "publishers and churners")

	if s.quiet && !s.closeEarly {
		s.checkStats(t)
	}
	switch err := s.shutdown(ctx, t); {
	case s.closeEarly && !errors.Is(err, multicast.ErrClosed):
		t.Errorf("Shutdown after Close = %v, want ErrClosed", err)
	case !s.closeEarly && err != nil:
		t.Errorf("Shutdown = %v, want nil", err)
	}
	s.wait(t, &s.loops, "SubscribeSeq loops")
	if stats := s.g.Stats(); len(stats) != 0 {
		t.Errorf("Stats after Close are for %d subscribers, want none", len(stats))
	}
}

// publisher publishes stressOps times unique numbers, alone or in a batch, each time with a random delivery and
// timeout.
func (s *stress) publisher(ctx context.Context, t *testing.T) {
	t.Helper()
	publishes := make([]stressPublish, 0, stressOps)
	for range stressOps {
		size := 1
		if randN(3) == 0 {
			size = 1 + randN(stressBatch)
		}
		last := int(s.next.Add(int64(size)))
		var batch message.Slice[int]
		for n := last - size + 1; n <= last; n++ {
			batch.Add(n)
		}
		publishCtx, cancel, options := stressMessage(ctx)
		start := s.clock.Add(1)
		p := recovered(func() {
			if size == 1 {
				s.g.Publish(publishCtx, last, options...)
			} else {
				s.g.PublishBatch(publishCtx, &batch, options...)
			}
		})
		end := s.clock.Add(1)
		cancel()
		if p != nil {
			t.Errorf("publishing %v panicked: %v", batch, p)
		}
		for _, n := range batch {
			publishes = append(publishes, stressPublish{number: n, start: start, end: end})
		}
		// So that workers take turns with GOMAXPROCS 1 too.
		runtime.Gosched()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishes = append(s.publishes, publishes...)
}

// churn starts and ends subscriptions stressOps times, keeping at most stressLive at once, and closes the Group
// at op closeAt, if it is one.
func (s *stress) churn(ctx context.Context, t *testing.T, closeAt int) {
	t.Helper()
	var live []*stressSub
	for op := range stressOps {
		switch {
		case op == closeAt:
			if err := s.close(); err != nil {
				t.Errorf("Close = %v, want nil", err)
			}
		case len(live) == 0 || (len(live) < stressLive && randN(2) == 0):
			if sub := s.subscribe(ctx, t); sub != nil {
				live = append(live, sub)
			}
		default:
			i := randN(len(live))
			s.end(ctx, t, live[i])
			live = slices.Delete(live, i, i+1)
		}
		runtime.Gosched()
	}
}

// subscribe subscribes with Subscribe or SubscribeSeq and random options. It returns nil once the Group is
// closed.
func (s *stress) subscribe(ctx context.Context, t *testing.T) *stressSub {
	t.Helper()
	// Done only through cancel, like subscribeCtx, so that a subscriber left over fails the round.
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	sub := &stressSub{
		seq: randN(3) == 0, cancel: cancel, shut: &s.shut, got: map[int]stressOutcome{}, failed: map[int]bool{},
		fails: map[int]bool{}, done: make(chan uint64, 2),
	}
	options := []subscriber.Option[int]{
		subscriber.WithBuffer[int](randN(4)),
		subscriber.WithErrorHandler[int](func(ctx context.Context, err error) {
			// Evicted before it is reported.
			if errors.Is(err, subscriber.ErrEvicted) {
				earliest(&sub.gone, s.clock.Add(1))
			}
			sub.report(ctx, err)
		}),
	}
	// So that ctx and Close discard too.
	if randN(2) == 0 {
		options = append(options, subscriber.WithUnsubscribeOptions[int](subscriber.WithUnsubscribeDiscard()))
	}
	if randN(2) == 0 {
		options = append(options, subscriber.WithAsyncLimit[int](1+randN(2)))
	}
	options = append(options, subscriber.WithDone[int](ctx, sub.done))
	if randN(3) == 0 {
		sub.replay = 1 + randN(stressReplay)
		options = append(options, subscriber.WithReplay(sub.replayed))
	}
	if randN(2) == 0 {
		options = append(options, subscriber.WithEvict[int](sub.evicter()))
	}
	switch d := time.Duration(randN(int(stressTimeout))); randN(6) {
	case 0:
		options = append(options, subscriber.WithHolder[int](&stressHolder{capped: capped{n: math.MaxInt, d: d}, sub: sub}))
	case 1:
		options = append(options, subscriber.WithHolder(holder.NewBatch[int](d, 1+randN(stressBatch))))
	}
	if randN(2) == 0 {
		options = append(options, subscriber.WithBatchHandler(s.handleBatch(sub)))
	}

	var (
		seq iter.Seq2[int, func(error)]
		err error
	)
	sub.subscribing = s.clock.Add(1)
	if sub.seq {
		sub.id, seq, err = s.g.SubscribeSeq(ctx, options...)
	} else {
		sub.id, err = s.g.Subscribe(ctx, s.handle(sub), options...)
	}
	sub.subscribed = s.clock.Add(1)
	if err != nil {
		cancel()
		// Close takes its tick before closing, so a Subscribe it refused sees it.
		if !errors.Is(err, multicast.ErrClosed) || s.closing.Load() == 0 {
			t.Errorf("subscribing = %v, want nil, or ErrClosed once closed", err)
		}

		return nil
	}
	if sub.seq {
		s.loops.Go(func() { s.loop(sub, seq) })
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = append(s.subs, sub)

	return sub
}

// end ends sub with Unsubscribe, with or without discard, by cancelling its ctx, or from its own handle or loop body.
func (s *stress) end(ctx context.Context, t *testing.T, sub *stressSub) {
	t.Helper()
	var options []subscriber.UnsubscribeOption
	switch randN(5) {
	case 0:
		options = append(options, subscriber.WithUnsubscribeDiscard())
	case 1:
		options = append(options, subscriber.WithUnsubscribeDeliver())
	case 2:
		earliest(&sub.leaving, s.clock.Add(1))
		sub.cancel()

		return
	case 3:
		// handle or the loop body records leaving itself, on the next message.
		sub.leave.Store(true)

		return
	}
	if err := s.unsubscribe(ctx, sub, sub.id, options...); err != nil {
		t.Errorf("Unsubscribe(%d) = %v, want nil, or *SubscriberNotFoundError once closed", sub.id, err)
	}
}

// close closes the Group, and records the ticks around the first Close.
func (s *stress) close() error {
	s.closing.CompareAndSwap(0, s.clock.Add(1))
	err := s.g.Close()
	s.closed.CompareAndSwap(0, s.clock.Add(1))

	return err
}

// shutdown shuts down, records the ticks around it if it is the first Close, and sets shut once it returns. It fails
// with the round's stacks if Shutdown still waits after deadlockTimeout.
func (s *stress) shutdown(ctx context.Context, t *testing.T) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, deadlockTimeout)
	defer cancel()

	s.closing.CompareAndSwap(0, s.clock.Add(1))
	err := s.g.Shutdown(ctx)
	s.closed.CompareAndSwap(0, s.clock.Add(1))
	s.shut.Store(true)
	s.mu.Lock()
	for _, sub := range s.subs {
		sub.doneAtShut = len(sub.done)
	}
	s.mu.Unlock()
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown still waiting after %v: deadlock. The round's goroutines:\n%s", deadlockTimeout, strings.Join(s.goroutines(t), "\n\n"))
	}

	return err
}

// unsubscribe unsubscribes sub, whose ID is id, and records the ticks around it. Once closed, sub may be gone already.
func (s *stress) unsubscribe(ctx context.Context, sub *stressSub, id uint64, options ...subscriber.UnsubscribeOption) error {
	earliest(&sub.leaving, s.clock.Add(1))
	err := s.g.Unsubscribe(ctx, id, options...)
	switch {
	case err == nil:
		earliest(&sub.gone, s.clock.Add(1))

		return nil
	case isNotFound(err) && s.closing.Load() != 0:
		return nil
	case isNotFound(err) && sub.evictOn != "":
		// Its error handler may not have been told yet: check then that it was.
		sub.notFound.Store(true)

		return nil
	default:
		return err
	}
}

// handle records each message, pauses now and then, unsubscribes itself once sub.leave is set, and fails on multiples
// of stressFailEvery. It takes the ID as an argument, since sub.id is set only once Subscribe returns.
func (s *stress) handle(sub *stressSub) func(context.Context, uint64, int) error {
	return func(ctx context.Context, id uint64, n int) error {
		fails := n%stressFailEvery == 0
		sub.handled(n, fails)
		s.pauseOrLeave(ctx, sub, id)
		if fails {
			return handleError(n)
		}

		return nil
	}
}

// handleBatch is handle for a batch: it fails for every value of a batch holding a multiple of stressFailEvery.
func (s *stress) handleBatch(sub *stressSub) subscriber.Handler[message.Batch[int]] {
	return func(ctx context.Context, id uint64, batch message.Batch[int]) error {
		numbers := slices.Collect(batch.All())
		fails := slices.ContainsFunc(numbers, func(n int) bool { return n%stressFailEvery == 0 })
		for _, n := range numbers {
			sub.handled(n, fails)
		}
		sub.mu.Lock()
		sub.batches++
		sub.mu.Unlock()
		s.pauseOrLeave(ctx, sub, id)
		if fails {
			return stressBatchError(numbers)
		}

		return nil
	}
}

// pauseOrLeave pauses now and then, and unsubscribes the subscriber once sub.leave is set.
func (s *stress) pauseOrLeave(ctx context.Context, sub *stressSub, id uint64) {
	stressPause()
	if sub.leave.CompareAndSwap(true, false) {
		var options []subscriber.UnsubscribeOption
		if randN(2) == 0 {
			options = append(options, subscriber.WithUnsubscribeDiscard())
		}
		if err := s.unsubscribe(ctx, sub, id, options...); err != nil {
			sub.unexpect(err)
		}
	}
}

// loop ranges over seq, doing what handle does, until sub.leave is set.
func (s *stress) loop(sub *stressSub, seq iter.Seq2[int, func(error)]) {
	for n, fail := range seq {
		fails := n%stressFailEvery == 0
		sub.handled(n, fails)
		stressPause()
		if fails {
			fail(handleError(n))
		}
		if sub.leave.Load() {
			earliest(&sub.leaving, s.clock.Add(1))

			break
		}
	}
}

// checkStats waits until every remaining subscriber's Stats match what it got, as they do once idle, or fails after
// deadlockTimeout.
func (s *stress) checkStats(t *testing.T) {
	t.Helper()
	subs := make(map[uint64]*stressSub, len(s.subs))
	for _, sub := range s.subs {
		subs[sub.id] = sub
	}

	deadline := time.Now().Add(deadlockTimeout)
	for {
		mismatch := statsMismatch(s.g.Stats(), subs)
		if mismatch == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("Stats still do not add up after %v: %s", deadlockTimeout, mismatch)

			return
		}
		time.Sleep(time.Millisecond)
	}
}

// check checks what each subscriber got, and reports the first few subscribers that got something wrong.
func (s *stress) check(t *testing.T) {
	t.Helper()
	const reported = 5
	byNumber := make(map[int]stressPublish, len(s.publishes))
	for _, p := range s.publishes {
		byNumber[p.number] = p
	}
	// Every round closes, so both are set.
	closing, closed := s.closing.Load(), s.closed.Load()

	failing := 0
	for i, sub := range s.subs {
		problems := sub.problems(s.publishes, byNumber, closing, closed)
		if len(problems) == 0 {
			continue
		}
		if failing++; failing <= reported {
			t.Errorf("subscriber %d (%d, SubscribeSeq: %t, ticks: subscribing %d, subscribed %d, leaving %d, gone %d):\n%s",
				i, sub.id, sub.seq, sub.subscribing, sub.subscribed, sub.leaving.Load(), sub.gone.Load(),
				strings.Join(problems, "\n"))
		}
	}
	if failing > reported {
		t.Errorf("and %d more subscribers", failing-reported)
	}
}

// wait waits for wg, or fails with the stacks of the round's goroutines after deadlockTimeout.
func (s *stress) wait(t *testing.T, wg *sync.WaitGroup, what string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(deadlockTimeout):
		t.Fatalf("still waiting for %s after %v: deadlock. The round's goroutines:\n%s", what, deadlockTimeout, strings.Join(s.goroutines(t), "\n\n"))
	}
}

// waitGoroutines waits until none of the round's goroutines is left, or fails with their stacks after
// deadlockTimeout. It must not be called from one of them.
func (s *stress) waitGoroutines(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(deadlockTimeout)
	for {
		left := s.goroutines(t)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines still running %v after Close:\n%s", deadlockTimeout, strings.Join(left, "\n\n"))
		}
		time.Sleep(time.Millisecond)
	}
}

// goroutines returns the round's goroutines with their stacks, as pprof prints them.
func (s *stress) goroutines(t *testing.T) []string {
	t.Helper()
	var profile bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&profile, 1); err != nil {
		t.Fatalf("goroutine profile: %v", err)
	}
	label := fmt.Sprintf("%q:%q", stressLabel, s.label)
	var records []string
	for record := range strings.SplitSeq(profile.String(), "\n\n") {
		if strings.Contains(record, "# labels: ") && strings.Contains(record, label) {
			records = append(records, record)
		}
	}

	return records
}

// replayed is the subscriber's replay: -1 down to -sub.replay, recording those yield returned true for.
func (sub *stressSub) replayed(yield func(int) bool) {
	for n := -1; n >= -sub.replay; n-- {
		if !yield(n) {
			return
		}
		sub.mu.Lock()
		sub.yielded = append(sub.yielded, n)
		sub.mu.Unlock()
	}
}

// handled records that handle, the loop body or the batch handler got n, and whether it fails for it.
func (sub *stressSub) handled(n int, fails bool) {
	sub.record(n, stressHandled)
	sub.mu.Lock()
	defer sub.mu.Unlock()
	sub.fails[n] = fails
}

// record records that the subscriber got n, handled or reported as outcome.
func (sub *stressSub) record(n int, outcome stressOutcome) {
	sub.checkShut(n)
	if outcome == stressHandled && len(sub.done) != 0 {
		sub.unexpect(fmt.Errorf("%w: %d", errAfterDone, n))
	}
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if outcome == stressHandled {
		if n < 0 && sub.live {
			sub.unexpected = append(sub.unexpected, fmt.Errorf("%w: %d", errReplayLate, n))
		}
		sub.live = sub.live || n > 0
	}
	if _, ok := sub.got[n]; ok {
		sub.twice = append(sub.twice, n)

		return
	}
	sub.got[n] = outcome
}

// report is the subscriber's error handler.
func (sub *stressSub) report(_ context.Context, err error) {
	var (
		failed      handleError
		batchFailed stressBatchError
		evicted     *subscriber.EvictedError[int]
		closed      *subscriber.ClosedError[int]
		timeout     *subscriber.TimeoutError[int]
		dropped     *subscriber.DroppedError[int]
		numbers     []int
		outcome     stressOutcome
	)
	// Then recorded as the timeout or drop it wraps.
	if errors.As(err, &evicted) {
		sub.evict(stressNumbers(evicted.Message, evicted.Batch))
	}
	switch {
	case errors.As(err, &failed):
		sub.fail(int(failed))

		return
	case errors.As(err, &batchFailed):
		for _, n := range batchFailed {
			sub.fail(n)
		}

		return
	case errors.As(err, &closed):
		numbers, outcome = stressNumbers(closed.Message, closed.Batch), stressClosed
	case errors.As(err, &timeout):
		numbers, outcome = stressNumbers(timeout.Message, timeout.Batch), stressTimedOut
	case errors.As(err, &dropped):
		numbers, outcome = stressNumbers(dropped.Message, dropped.Batch), stressDropped
	default:
		sub.unexpect(err)

		return
	}
	for _, n := range numbers {
		sub.record(n, outcome)
	}
}

// fail records that handle failed for n.
func (sub *stressSub) fail(n int) {
	sub.checkShut(n)
	if len(sub.done) != 0 {
		sub.unexpect(fmt.Errorf("%w: failed for %d", errAfterDone, n))
	}
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub.failed[n] {
		sub.twice = append(sub.twice, n)

		return
	}
	sub.failed[n] = true
}

// evicter sets sub.evictOn and returns an evict picking, at random, losses, handle's errors, or the kth error of any kind.
// It records a *subscriber.ClosedError as unexpected.
func (sub *stressSub) evicter() func(error) bool {
	var (
		pick func(error) bool
		seen atomic.Int64
	)
	switch k := 1 + randN(3); randN(3) {
	case 0:
		sub.evictOn = "losses"
		pick = func(err error) bool {
			return errors.Is(err, subscriber.ErrTimeout) || errors.Is(err, subscriber.ErrDropped)
		}
	case 1:
		sub.evictOn = "handle's errors"
		pick = func(err error) bool { return errors.As(err, new(handleError)) || errors.As(err, new(stressBatchError)) }
	default:
		// Called from several goroutines at once.
		sub.evictOn = fmt.Sprintf("error %d", k)
		pick = func(error) bool { return seen.Add(1) >= int64(k) }
	}

	return func(err error) bool {
		if errors.Is(err, subscriber.ErrClosed) {
			sub.unexpect(fmt.Errorf("%w: %w", errEvictClosed, err))
		}

		return pick(err)
	}
}

// evict records that the loss of numbers, one message or a batch, evicted the subscriber.
func (sub *stressSub) evict(numbers []int) {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub.evictions++; sub.evictions == 1 {
		sub.evicted = numbers
	}
}

// checkShut records n as unexpected if Shutdown has returned already. Every Publish has returned by then, so nothing
// else may report n.
func (sub *stressSub) checkShut(n int) {
	if sub.shut.Load() {
		sub.unexpect(fmt.Errorf("%w: %d", errAfterShutdown, n))
	}
}

// unexpect records an error the subscriber should not have got.
func (sub *stressSub) unexpect(err error) {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	sub.unexpected = append(sub.unexpected, err)
}

// problems checks what the subscriber got against publishes, which byNumber indexes, given the ticks around the
// first Close.
func (sub *stressSub) problems(publishes []stressPublish, byNumber map[int]stressPublish, closing, closed int64) []string {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	var problems []string
	if len(sub.twice) != 0 {
		problems = append(problems, fmt.Sprintf("got %v twice", first(sub.twice)))
	}
	if len(sub.unexpected) != 0 {
		problems = append(problems, fmt.Sprintf("got unexpected errors %v", first(sub.unexpected)))
	}
	if sub.evictOn == "" && sub.evictions != 0 || sub.evictions > 1 {
		problems = append(problems, fmt.Sprintf("evicted %d times, evicting on %q", sub.evictions, sub.evictOn))
	}
	if sub.notFound.Load() && sub.evictions == 0 {
		problems = append(problems, "Unsubscribe found no subscriber before Close, but it was never evicted")
	}
	problems = append(problems, sub.optionProblems()...)

	// Every message published entirely while it was subscribed, and none published entirely outside that.
	leaving, gone := sub.left(byNumber, closing), min(tickOrNever(&sub.gone), closed)
	var missing, extra []int
	for _, p := range publishes {
		if _, ok := sub.got[p.number]; !ok && p.start > sub.subscribed && p.end < leaving {
			missing = append(missing, p.number)
		}
	}
	for n := range sub.got {
		if p, ok := byNumber[n]; n > 0 && (!ok || p.end < sub.subscribing || p.start > gone) {
			extra = append(extra, n)
		}
	}
	if len(missing) != 0 {
		slices.Sort(missing)
		problems = append(problems, fmt.Sprintf("missed %d messages published while it was subscribed: %v, the first %+v",
			len(missing), first(missing), byNumber[missing[0]]))
	}
	if len(extra) != 0 {
		slices.Sort(extra)
		problems = append(problems, fmt.Sprintf("got %d messages published before it subscribed or after it was unsubscribed: %v, the first %+v",
			len(extra), first(extra), byNumber[extra[0]]))
	}

	// handle, the loop body or the batch handler failed for every number it got and said it failed for.
	var wrongFailures []int
	for n, outcome := range sub.got {
		if fails := outcome == stressHandled && sub.fails[n]; fails != sub.failed[n] {
			wrongFailures = append(wrongFailures, n)
		}
	}
	for n := range sub.failed {
		if outcome, ok := sub.got[n]; !ok || outcome != stressHandled {
			wrongFailures = append(wrongFailures, n)
		}
	}
	if len(wrongFailures) != 0 {
		slices.Sort(wrongFailures)
		problems = append(problems, fmt.Sprintf("the error handler got a wrong set of handle's failures, with %v wrong", first(wrongFailures)))
	}

	return problems
}

// left returns the earliest tick before something removed the subscriber, given the first Close's. sub.mu must be held.
func (sub *stressSub) left(byNumber map[int]stressPublish, closing int64) int64 {
	leaving := min(tickOrNever(&sub.leaving), closing)
	if sub.evictions == 0 {
		return leaving
	}
	// Evicted by those messages' Publish or handle, once a Publish of one started, or by a replayed value.
	for _, n := range sub.evicted {
		p, ok := byNumber[n]
		if !ok {
			return min(leaving, sub.subscribing)
		}
		leaving = min(leaving, p.start)
	}

	return leaving
}

// optionProblems checks what done and the replay got. sub.mu must be held.
func (sub *stressSub) optionProblems() []string {
	var problems []string
	// Every subscriber here runs, so done gets the ID once, before Shutdown returns.
	if sub.doneAtShut != 1 {
		problems = append(problems, fmt.Sprintf("done held %d IDs when Shutdown returned, want 1", sub.doneAtShut))
	}
	if got := received(sub.done); len(got) != 1 || got[0] != sub.id {
		problems = append(problems, fmt.Sprintf("done got %v, want %v once", got, sub.id))
	}
	// It got each number it replayed that yield returned true for, and no other.
	for _, n := range sub.yielded {
		if _, ok := sub.got[n]; !ok {
			problems = append(problems, fmt.Sprintf("replayed %d, but neither handled nor reported it", n))
		}
	}
	for n := range sub.got {
		if n < 0 && !slices.Contains(sub.yielded, n) {
			problems = append(problems, fmt.Sprintf("got %d, which it did not replay, or yield returned false for", n))
		}
	}

	return problems
}

// statsMismatch returns how the Stats of a subscriber differ from what it got, or "" if none do.
func statsMismatch(stats []subscriber.Stats, subs map[uint64]*stressSub) string {
	for _, got := range stats {
		sub, ok := subs[got.SubscriberID]
		if !ok {
			return fmt.Sprintf("Stats for subscriber %d, which never subscribed", got.SubscriberID)
		}

		sub.mu.Lock()
		counts := make(map[stressOutcome]uint64, len(sub.got))
		for _, outcome := range sub.got {
			counts[outcome]++
		}
		failed, batches := uint64(len(sub.failed)), sub.batches
		sub.mu.Unlock()

		// Nothing queued, and HandleTime cannot be known.
		want := subscriber.Stats{
			SubscriberID: got.SubscriberID,
			Buffer:       got.Buffer,
			Delivered:    counts[stressHandled],
			Handled:      counts[stressHandled] - failed,
			Failed:       failed,
			TimedOut:     counts[stressTimedOut],
			Dropped:      counts[stressDropped],
			Batches:      batches,
			HandleTime:   got.HandleTime,
		}
		if got != want || counts[stressClosed] != 0 {
			return fmt.Sprintf("got Stats %+v, want %+v, with %d messages reported closed, want 0", got, want, counts[stressClosed])
		}
	}

	return ""
}

// stressHolder delays each message, merging none, so that the subscriber gets every one, and releases what it holds
// once the subscriber is unsubscribed. It records a Hold while a message held is due, which the subscriber must
// release first.
type stressHolder struct {
	capped

	sub *stressSub
}

func (h *stressHolder) Hold(m message.Message[int], now time.Time) (int, bool) {
	if len(h.due) != 0 && !h.due[0].After(now) {
		h.sub.unexpect(fmt.Errorf("%w: %d", errHeldDue, m.Value))
	}

	return h.capped.Hold(m, now)
}

// stressBatchError is the batch handler's error, for a batch of these numbers.
type stressBatchError []int

func (e stressBatchError) Error() string {
	return fmt.Sprintf("handling %v failed", []int(e))
}

// stressNumbers returns the numbers an error is about: msg, or those of batch if not nil.
func stressNumbers(msg int, batch message.Batch[int]) []int {
	if batch == nil {
		return []int{msg}
	}

	return slices.Collect(batch.All())
}

// stressMessage returns ctx and options for a Publish: a random delivery, and a timeout on the message, on ctx, or
// none. cancel ends the ctx it returns.
func stressMessage(ctx context.Context) (context.Context, context.CancelFunc, []message.Option[int]) {
	deliveries := []message.Option[int]{
		message.WithSync[int](), message.WithParallel[int](), message.WithAsync[int](), message.WithNonBlocking[int](),
	}
	options := []message.Option[int]{deliveries[randN(len(deliveries))]}
	timeout := 1 + time.Duration(randN(int(stressTimeout)))
	switch randN(3) {
	case 0:
		options = append(options, message.WithTimeout[int](timeout))
	case 1:
		// Cancelled once Publish returns, so that async sends race it.
		ctx, cancel := context.WithTimeout(ctx, timeout)

		return ctx, cancel, options
	}

	return ctx, func() {}, options
}

// stressPause sleeps now and then, so that Publish calls time out or drop messages.
func stressPause() {
	if randN(8) == 0 {
		time.Sleep(time.Duration(randN(int(stressTimeout))))
	}
}

// earliest stores tick in v, unless v holds an earlier one.
func earliest(v *atomic.Int64, tick int64) {
	for {
		old := v.Load()
		if (old != 0 && old <= tick) || v.CompareAndSwap(old, tick) {
			return
		}
	}
}

// tickOrNever returns the tick v holds, or the latest possible one if it holds none.
func tickOrNever(v *atomic.Int64) int64 {
	if tick := v.Load(); tick != 0 {
		return tick
	}

	return math.MaxInt64
}

// first returns the first few values, so that a failure does not print thousands.
func first[T any](values []T) []T {
	return values[:min(len(values), 5)]
}

// randN returns a random number in [0, n).
func randN(n int) int {
	return rand.IntN(n) //nolint:gosec // A test needs no cryptographic randomness.
}
