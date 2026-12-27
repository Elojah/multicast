package slice_test

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/elojah/multicast/pkg/atomic/slice"
)

// A slice Load returned keeps its elements whatever writes come after.
func TestSlice(t *testing.T) {
	t.Parallel()

	var s slice.Slice[int]
	for _, e := range []int{3, 1, 4, 2} {
		s.Insert(e, cmp.Compare[int])
	}
	loaded := s.Load()
	if want := []int{1, 2, 3, 4}; !slices.Equal(loaded, want) {
		t.Fatalf("Load() = %v after Insert, want %v", loaded, want)
	}

	if e, ok := s.Delete(func(e int) bool { return e%2 == 0 }); !ok || e != 2 {
		t.Errorf("Delete(even) = %d, %t, want 2, true", e, ok)
	}
	if _, ok := s.Delete(func(e int) bool { return e > 4 }); ok {
		t.Error("Delete(> 4) found an element")
	}
	if got, want := s.Load(), []int{1, 3, 4}; !slices.Equal(got, want) {
		t.Errorf("Load() = %v after Delete, want %v", got, want)
	}
	if got, want := s.Clear(), []int{1, 3, 4}; !slices.Equal(got, want) {
		t.Errorf("Clear() = %v, want %v", got, want)
	}
	if got := s.Load(); got != nil {
		t.Errorf("Load() = %v after Clear, want nil", got)
	}

	if want := []int{1, 2, 3, 4}; !slices.Equal(loaded, want) {
		t.Errorf("a slice loaded before the writes became %v, want %v", loaded, want)
	}
}

// A slice loaded before an Append keeps its elements, whichever write made the array Append writes to. Appends share it
// until it is full, rather than copy it each time.
func TestSlice_Append(t *testing.T) {
	t.Parallel()

	const n = 1000
	for _, tt := range []struct {
		name  string
		write func(s *slice.Slice[int])
		want  []int // left by write, from 0 to 3
	}{
		{"Append", func(*slice.Slice[int]) {}, []int{0, 1, 2, 3}},
		{"Insert", func(s *slice.Slice[int]) { s.Insert(2, cmp.Compare[int]) }, []int{0, 1, 2, 2, 3}},
		{"Delete", func(s *slice.Slice[int]) { s.Delete(func(e int) bool { return e == 3 }) }, []int{0, 1, 2}},
		{"DeleteFunc", func(s *slice.Slice[int]) { s.DeleteFunc(func(e int) bool { return e > 1 }) }, []int{0, 1}},
		{"Clear", func(s *slice.Slice[int]) { s.Clear() }, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var s slice.Slice[int]
			for e := range 4 {
				s.Append(e)
			}
			before := s.Load()
			tt.write(&s)

			want := slices.Clone(tt.want)
			loaded, arrays := append(make([][]int, 0, 1+n), s.Load()), map[*int]bool{}
			for e := range n {
				s.Append(-e)
				want = append(want, -e)
				loaded = append(loaded, s.Load())
				arrays[&s.Load()[0]] = true
			}
			for i, got := range loaded {
				if !slices.Equal(got, want[:len(tt.want)+i]) {
					t.Fatalf("Load() after %d Append became %v, want %v", i, got, want[:len(tt.want)+i])
				}
			}
			if want := []int{0, 1, 2, 3}; !slices.Equal(before, want) {
				t.Errorf("Load() before the writes became %v, want %v", before, want)
			}
			if got, most := len(arrays), 50; got > most {
				t.Errorf("%d Append made %d arrays, want %d at most", n, got, most)
			}
		})
	}
}

// DeleteFunc removes all the elements match accepts, which it asks once about each, and only those.
func TestSlice_DeleteFunc(t *testing.T) {
	t.Parallel()

	all := []int{1, 2, 3, 4, 5}
	for _, tt := range []struct {
		name  string
		match func(e int) bool
		want  []int
	}{
		{"none", func(int) bool { return false }, all},
		{"first", func(e int) bool { return e == 1 }, []int{2, 3, 4, 5}},
		{"last", func(e int) bool { return e == 5 }, []int{1, 2, 3, 4}},
		{"some", func(e int) bool { return e%2 == 0 }, []int{1, 3, 5}},
		{"all", func(int) bool { return true }, []int{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var s slice.Slice[int]
			s.DeleteFunc(tt.match) // empty
			for _, e := range all {
				s.Append(e)
			}
			loaded := s.Load()
			var asked []int
			s.DeleteFunc(func(e int) bool {
				asked = append(asked, e)

				return tt.match(e)
			})
			if got := s.Load(); !slices.Equal(got, tt.want) {
				t.Errorf("Load() = %v after DeleteFunc, want %v", got, tt.want)
			}
			if !slices.Equal(asked, all) {
				t.Errorf("match got %v, want %v", asked, all)
			}
			if !slices.Equal(loaded, all) {
				t.Errorf("a slice loaded before DeleteFunc became %v, want %v", loaded, all)
			}
		})
	}
}

// Racing writes are each applied once, and racing Deletes of one element find it once.
func TestSlice_Concurrent(t *testing.T) {
	t.Parallel()

	const writers = 10
	var (
		s       slice.Slice[int]
		deleted atomic.Int64
		wg      sync.WaitGroup
	)
	for e := range writers {
		wg.Go(func() { s.Insert(e, cmp.Compare[int]) })
		wg.Go(func() {
			if loaded := s.Load(); !slices.IsSorted(loaded) {
				t.Errorf("Load() = %v during racing Insert, want it sorted", loaded)
			}
		})
	}
	wg.Wait()
	if got := s.Load(); len(got) != writers || !slices.IsSorted(got) {
		t.Fatalf("Load() = %v after %d racing Insert, want 0 to %d sorted", got, writers, writers-1)
	}

	for range writers {
		wg.Go(func() {
			if _, ok := s.Delete(func(e int) bool { return e == 0 }); ok {
				deleted.Add(1)
			}
		})
	}
	wg.Wait()
	if got := deleted.Load(); got != 1 {
		t.Errorf("racing Delete of one element found it %d times, want once", got)
	}

	for e := range writers {
		wg.Go(func() { s.Append(writers + e) })
		wg.Go(func() { s.DeleteFunc(func(got int) bool { return got == e }) })
		wg.Go(func() {
			sum := 0
			for _, e := range s.Load() { // reads each element, for the race detector
				sum += e
			}
			if most := 2 * writers * writers; sum > most {
				t.Errorf("Load() adds up to %d during racing writes, want %d at most", sum, most)
			}
		})
	}
	wg.Wait()
	got := slices.Sorted(slices.Values(s.Load()))
	if len(got) != writers || got[0] != writers || got[writers-1] != 2*writers-1 {
		t.Errorf("Load() = %v after racing Append and DeleteFunc, want %d to %d", got, writers, 2*writers-1)
	}
}
