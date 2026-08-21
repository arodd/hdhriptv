package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

func scheduledSuccessSettingKey(jobName string) (string, error) {
	jobName = strings.TrimSpace(jobName)
	if jobName == "" {
		return "", fmt.Errorf("job name is required")
	}
	return fmt.Sprintf("jobs.%s.last_scheduled_success_at", jobName), nil
}

// RecordScheduledSuccess persists the most recent successful schedule-triggered
// completion timestamp for one job.
func (s *Store) RecordScheduledSuccess(ctx context.Context, jobName string, finishedAt int64) error {
	key, err := scheduledSuccessSettingKey(jobName)
	if err != nil {
		return err
	}
	if finishedAt <= 0 {
		return fmt.Errorf("finished_at must be greater than zero")
	}
	if err := s.SetSetting(ctx, key, strconv.FormatInt(finishedAt, 10)); err != nil {
		return fmt.Errorf("record scheduled success %q: %w", jobName, err)
	}
	return nil
}

// LatestScheduledSuccess loads the most recent successful schedule-triggered
// completion timestamp for one job.
func (s *Store) LatestScheduledSuccess(ctx context.Context, jobName string) (int64, error) {
	key, err := scheduledSuccessSettingKey(jobName)
	if err != nil {
		return 0, err
	}

	value, err := s.GetSetting(ctx, key)
	if err != nil {
		if err == sql.ErrNoRows {
			return 0, nil
		}
		return 0, fmt.Errorf("latest scheduled success %q: %w", jobName, err)
	}

	value = strings.TrimSpace(value)
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse latest scheduled success %q: %w", jobName, err)
	}
	if parsed <= 0 {
		return 0, nil
	}
	return parsed, nil
}
