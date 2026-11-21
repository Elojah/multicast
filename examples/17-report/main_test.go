package main

func Example() {
	main()

	// Output:
	// 1000 frames from about 162 meters
	//   meter 0: about 27 frames, at most 28
	//   meter 2: about 27 frames, at most 27
	//   meter 6: about 26 frames, at most 26
	//   litres: median 9.7, 99th percentile 42.9
	// 1000 frames from about 151 meters
	//   meter 0: about 31 frames, at most 31
	//   meter 2: about 25 frames, at most 25
	//   meter 19: about 22 frames, at most 22
	//   litres: median 9.4, 99th percentile 43.2
}
