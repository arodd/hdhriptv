package ui

import "testing"

func TestTemplatesParse(t *testing.T) {
	if _, err := ParseTemplates(); err != nil {
		t.Fatalf("ParseTemplates() error = %v", err)
	}
}
