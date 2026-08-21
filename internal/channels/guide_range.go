package channels

import "fmt"

// ValidateTraditionalGuideStart ensures the first traditional guide number
// leaves room for the reserved dynamic guide range.
func ValidateTraditionalGuideStart(startGuideNumber int) error {
	if startGuideNumber < 1 {
		return fmt.Errorf("must be at least 1")
	}
	if startGuideNumber >= DynamicGuideStart {
		return fmt.Errorf("must be less than %d", DynamicGuideStart)
	}
	return nil
}

// ValidateTraditionalGuideRange ensures the effective traditional channel guide
// span does not overlap the reserved dynamic guide range.
func ValidateTraditionalGuideRange(startGuideNumber, channelCount int) error {
	if err := ValidateTraditionalGuideStart(startGuideNumber); err != nil {
		return err
	}
	if channelCount < 0 {
		return fmt.Errorf("channel count must be zero or greater")
	}
	if channelCount == 0 {
		return nil
	}

	lastGuideNumber := int64(startGuideNumber) + int64(channelCount) - 1
	if lastGuideNumber >= int64(DynamicGuideStart) {
		return fmt.Errorf(
			"range %d-%d overlaps dynamic guide range starting at %d",
			startGuideNumber,
			lastGuideNumber,
			DynamicGuideStart,
		)
	}
	return nil
}
