package channels

import "testing"

func TestNormalizeDynamicChannelQueryUpdateInputPreservesQualityFloor(t *testing.T) {
	bitrate := int64(1_500_000)
	resolution := 720
	update := DynamicChannelQueryUpdate{
		QualityFloor: &QualityFloor{
			MinBitrateBPS: &bitrate,
			MinResolution: &resolution,
		},
	}
	normalized, err := normalizeDynamicChannelQueryUpdateInput(update)
	if err != nil {
		t.Fatalf("normalizeDynamicChannelQueryUpdateInput() error = %v", err)
	}
	if normalized.QualityFloor == nil ||
		normalized.QualityFloor.MinBitrateBPS == nil || *normalized.QualityFloor.MinBitrateBPS != 1_500_000 ||
		normalized.QualityFloor.MinResolution == nil || *normalized.QualityFloor.MinResolution != 720 {
		t.Fatalf("normalized QualityFloor = %+v, want preserved values", normalized.QualityFloor)
	}
}

func TestNormalizeDynamicChannelQueryUpdateInputRejectsNegativeQualityFloor(t *testing.T) {
	negative := int64(-1)
	_, err := normalizeDynamicChannelQueryUpdateInput(DynamicChannelQueryUpdate{
		QualityFloor: &QualityFloor{MinBitrateBPS: &negative},
	})
	if err == nil {
		t.Fatal("expected error for negative quality floor value")
	}
}

func TestNormalizeDynamicChannelQueryCreateInputPreservesQualityFloor(t *testing.T) {
	fps := 25.0
	create := DynamicChannelQueryCreate{
		Name:         "Block",
		GroupName:    "News",
		SearchQuery:  "news",
		QualityFloor: &QualityFloor{MinFPS: &fps},
	}
	normalized, err := normalizeDynamicChannelQueryCreateInput(create)
	if err != nil {
		t.Fatalf("normalizeDynamicChannelQueryCreateInput() error = %v", err)
	}
	if normalized.QualityFloor == nil || normalized.QualityFloor.MinFPS == nil || *normalized.QualityFloor.MinFPS != 25 {
		t.Fatalf("normalized QualityFloor = %+v, want preserved fps 25", normalized.QualityFloor)
	}
}
