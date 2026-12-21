package cmd

import (
	"reflect"
	"testing"
)

func TestSubjectCoveredBy(t *testing.T) {
	tests := []struct {
		pattern, subject string
		want             bool
	}{
		{"TEST_STREAM.*", "TEST_STREAM.subj", true},
		{"TEST_STREAM.*", "TEST_STREAM.*", true},
		{"TEST_STREAM.*", "custom.events", false},
		{"*.*", "custom.events", true},
		{"foo.>", "foo.bar.baz", true},
		{"foo.>", "foo", false},
		{">", "anything.at.all", true},
		{"foo.*", "*.bar", false},
		{"foo.*", "foo.*", true},
		{"*.bar", "foo.bar", true},
		{"foo.*", "foo.>", false},
	}
	for _, tc := range tests {
		if got := subjectCoveredBy(tc.pattern, tc.subject); got != tc.want {
			t.Errorf("subjectCoveredBy(%q, %q) = %v, want %v", tc.pattern, tc.subject, got, tc.want)
		}
	}
}

func TestDesiredStreamSubjects(t *testing.T) {
	tests := []struct {
		name, subject string
		want          []string
	}{
		{"TEST_STREAM", "TEST_STREAM.subj", []string{"TEST_STREAM.*"}},
		{"TEST_STREAM", "TEST_STREAM.*", []string{"TEST_STREAM.*"}},
		{"TEST_STREAM", "custom.events", []string{"TEST_STREAM.*", "custom.events"}},
		{"TEST_STREAM", "custom.*", []string{"TEST_STREAM.*", "custom.*"}},
		{"TEST_STREAM", "", []string{"TEST_STREAM.*"}},
	}
	for _, tc := range tests {
		if got := desiredStreamSubjects(tc.name, tc.subject); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("desiredStreamSubjects(%q, %q) = %v, want %v", tc.name, tc.subject, got, tc.want)
		}
	}
}

func TestMissingStreamSubjects(t *testing.T) {
	desired := []string{"TEST_STREAM.*", "custom.events"}
	tests := []struct {
		existing []string
		want     []string
	}{
		{[]string{"TEST_STREAM.*"}, []string{"custom.events"}},
		{[]string{"TEST_STREAM.*", "custom.events"}, nil},
		{[]string{"custom.>"}, []string{"TEST_STREAM.*"}},
		{nil, desired},
	}
	for _, tc := range tests {
		if got := missingStreamSubjects(desired, tc.existing); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("missingStreamSubjects(%v, %v) = %v, want %v", desired, tc.existing, got, tc.want)
		}
	}
}
