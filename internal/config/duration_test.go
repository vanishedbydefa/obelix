package config_test

import (
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/vanishedbydefa/obelix/internal/config"
)

func TestDuration_UnmarshalYAML(t *testing.T) {
	var d config.Duration
	if err := yaml.Unmarshal([]byte(`"5m"`), &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if d.AsDuration() != 5*time.Minute {
		t.Fatalf("expected 5m, got %v", d.AsDuration())
	}
}

func TestDuration_UnmarshalYAML_InvalidDuration(t *testing.T) {
	var d config.Duration
	if err := yaml.Unmarshal([]byte(`"not-a-duration"`), &d); err == nil {
		t.Fatal("expected an error for an invalid duration string")
	}
}

func TestDuration_UnmarshalYAML_WrongType(t *testing.T) {
	var d config.Duration
	// A YAML mapping can't decode into a string, so value.Decode(&s) itself fails.
	if err := yaml.Unmarshal([]byte("foo: bar"), &d); err == nil {
		t.Fatal("expected an error when the YAML node isn't a scalar string")
	}
}

func TestDuration_MarshalYAML(t *testing.T) {
	d := config.Duration(90 * time.Second)
	out, err := yaml.Marshal(d)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if got, want := string(out), "1m30s\n"; got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}
}
