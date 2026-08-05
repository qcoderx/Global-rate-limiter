package analytics

import "testing"

// The dashboard sends user-controlled query params. Filter.Normalize is
// the single place where they are validated before any SQL is built, so
// it is worth testing exhaustively.
func TestFilterNormalize(t *testing.T) {
	tests := []struct {
		name       string
		in         Filter
		wantErr    bool
		wantDays   int
		wantBucket string
	}{
		{
			name:    "client_id is mandatory",
			in:      Filter{Days: 30},
			wantErr: true,
		},
		{
			name:       "defaults to 30 days aggregated daily",
			in:         Filter{ClientID: "c"},
			wantDays:   30,
			wantBucket: "day",
		},
		{
			name:       "10 day range defaults to hourly buckets",
			in:         Filter{ClientID: "c", Days: 10},
			wantDays:   10,
			wantBucket: "hour",
		},
		{
			name:       "15 day range defaults to hourly buckets",
			in:         Filter{ClientID: "c", Days: 15},
			wantDays:   15,
			wantBucket: "hour",
		},
		{
			name:       "single day gets minute resolution",
			in:         Filter{ClientID: "c", Days: 1},
			wantDays:   1,
			wantBucket: "minute",
		},
		{
			name:       "absurd ranges are clamped, not rejected",
			in:         Filter{ClientID: "c", Days: 99999},
			wantDays:   365,
			wantBucket: "day",
		},
		{
			name:    "an injected bucket value is rejected",
			in:      Filter{ClientID: "c", Bucket: "day'); DROP TABLE usage_1m;--"},
			wantErr: true,
		},
		{
			name:       "explicit bucket is honoured",
			in:         Filter{ClientID: "c", Days: 30, Bucket: "minute"},
			wantDays:   30,
			wantBucket: "minute",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.in
			err := f.Normalize()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got filter %+v", f)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if f.Days != tt.wantDays {
				t.Errorf("Days = %d, want %d", f.Days, tt.wantDays)
			}
			if f.Bucket != tt.wantBucket {
				t.Errorf("Bucket = %q, want %q", f.Bucket, tt.wantBucket)
			}
		})
	}
}
