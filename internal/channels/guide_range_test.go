package channels

import (
	"strings"
	"testing"
)

func TestValidateTraditionalGuideStart(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name      string
		start     int
		wantError string
	}{
		{name: "valid", start: TraditionalGuideStart},
		{name: "zero", start: 0, wantError: "must be at least 1"},
		{name: "dynamic boundary", start: DynamicGuideStart, wantError: "must be less than"},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateTraditionalGuideStart(tc.start)
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("ValidateTraditionalGuideStart(%d) error = %v, want nil", tc.start, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("ValidateTraditionalGuideStart(%d) error = %v, want substring %q", tc.start, err, tc.wantError)
			}
		})
	}
}

func TestValidateTraditionalGuideRange(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name      string
		start     int
		count     int
		wantError string
	}{
		{name: "empty range", start: TraditionalGuideStart, count: 0},
		{name: "single channel at boundary minus one", start: DynamicGuideStart - 1, count: 1},
		{name: "overlaps dynamic range", start: DynamicGuideStart - 1, count: 2, wantError: "overlaps dynamic guide range"},
		{name: "negative count", start: TraditionalGuideStart, count: -1, wantError: "channel count must be zero or greater"},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateTraditionalGuideRange(tc.start, tc.count)
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("ValidateTraditionalGuideRange(%d, %d) error = %v, want nil", tc.start, tc.count, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("ValidateTraditionalGuideRange(%d, %d) error = %v, want substring %q", tc.start, tc.count, err, tc.wantError)
			}
		})
	}
}
