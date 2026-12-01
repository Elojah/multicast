package main

import (
	"context"
	"os"
	"strings"
)

// example runs args with input as stdin, and stdout and stderr as the example's output.
func example(input string, args ...string) {
	run(context.Background(), args, env{stdin: strings.NewReader(input), stdout: os.Stdout, stderr: os.Stdout})
}

// Each sensor's first reading, as awk '!seen[$1]++' would, in fixed memory.
func Example_dedup() {
	example("north 20\nsouth 21\nnorth 22\neast 19\nsouth 20\n", "dedup", "-f", "1")

	// Output:
	// north 20
	// south 21
	// east 19
}

// At most two alarms from each sensor per hour, so that a flapping door leaves room for the others.
func Example_quota() {
	example("door open\nwindow open\ndoor open\ndoor open\ndoor open\nwindow open\n", "quota", "-n", "2", "-w", "1h", "-f", "1")

	// Output:
	// door open
	// window open
	// door open
	// window open
}

// The two busiest paths of an access log, as sort | uniq -c | sort -rn | head -2 would, in one pass.
func Example_topk() {
	example("GET /\nGET /login\nGET /\nPOST /login\nGET /\nGET /about\n", "topk", "-k", "2", "-f", "2")

	// Output:
	// 3	/
	// 2	/login
}

// How many users logged in, as sort -u | wc -l would, in 16 KiB.
func Example_distinct() {
	example("alice\nbob\nalice\ncarol\nbob\n", "distinct")

	// Output:
	// 3
}

// The fastest, median and slowest response times, in milliseconds.
func Example_quantile() {
	example("12\n15\n11\n240\n14\n13\n16\n12\n15\n", "quantile", "-q", "0,0.5,1")

	// Output:
	// 11	14	240
}

// Each record to standard output, and to a command, here counting them once its input ends, after tee wrote them.
func Example_tee() {
	example("first\nsecond\n", "tee", "-e", "grep -c .")

	// Output:
	// first
	// second
	// 2
}
