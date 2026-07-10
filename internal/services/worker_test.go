package services

import "testing"

func TestParseGCSURI(t *testing.T) {
	tests := []struct {
		uri        string
		wantBucket string
		wantObject string
		wantErr    bool
	}{
		{"gs://bucket/path/to/object.mp4", "bucket", "path/to/object.mp4", false},
		{"gs://bucket/video-id/1080p/a2", "bucket", "video-id/1080p/a2", false},
		{"gs://bucket-only", "bucket-only", "", false},
		{"", "", "", true},
		{"http://bucket/object", "", "", true},
	}

	for _, tt := range tests {
		bucket, object, err := parseGCSURI(tt.uri)
		if (err != nil) != tt.wantErr {
			t.Errorf("parseGCSURI(%q) error = %v, wantErr %v", tt.uri, err, tt.wantErr)
			continue
		}
		if bucket != tt.wantBucket || object != tt.wantObject {
			t.Errorf("parseGCSURI(%q) = (%q, %q), want (%q, %q)", tt.uri, bucket, object, tt.wantBucket, tt.wantObject)
		}
	}
}
