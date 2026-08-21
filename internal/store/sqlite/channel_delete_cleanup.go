package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/arodd/hdhriptv/internal/channels"
)

func deleteChannelChildRowsTx(ctx context.Context, tx *sql.Tx, channelID int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM channel_sources WHERE channel_id = ?`, channelID); err != nil {
		return fmt.Errorf("delete channel sources for channel %d: %w", channelID, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM published_channel_dvr_map WHERE channel_id = ?`, channelID); err != nil {
		return fmt.Errorf("delete dvr mappings for channel %d: %w", channelID, err)
	}
	return nil
}

func deleteDynamicGeneratedChannelChildRowsTx(ctx context.Context, tx *sql.Tx, queryID int64) error {
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM channel_sources
		 WHERE channel_id IN (
			 SELECT channel_id
			 FROM published_channels
			 WHERE channel_class = ?
			   AND dynamic_query_id = ?
		 )`,
		channels.ChannelClassDynamicGenerated,
		queryID,
	); err != nil {
		return fmt.Errorf("delete channel sources for dynamic query %d generated channels: %w", queryID, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM published_channel_dvr_map
		 WHERE channel_id IN (
			 SELECT channel_id
			 FROM published_channels
			 WHERE channel_class = ?
			   AND dynamic_query_id = ?
		 )`,
		channels.ChannelClassDynamicGenerated,
		queryID,
	); err != nil {
		return fmt.Errorf("delete dvr mappings for dynamic query %d generated channels: %w", queryID, err)
	}
	return nil
}

func deleteDynamicGeneratedChannelsByChannelIDsTx(ctx context.Context, tx *sql.Tx, channelIDs []int64) (int, error) {
	channelIDs = normalizeUniquePositiveChannelIDs(channelIDs)
	if len(channelIDs) == 0 {
		return 0, nil
	}

	if err := deleteChannelChildRowsByChannelIDsTx(ctx, tx, channelIDs); err != nil {
		return 0, err
	}

	rowsDeleted := 0
	for start := 0; start < len(channelIDs); start += maxChannelIDsPerSourceBatch {
		end := start + maxChannelIDsPerSourceBatch
		if end > len(channelIDs) {
			end = len(channelIDs)
		}
		batch := channelIDs[start:end]
		args := make([]any, 0, len(batch)+1)
		args = append(args, channels.ChannelClassDynamicGenerated)
		for _, channelID := range batch {
			args = append(args, channelID)
		}
		result, err := tx.ExecContext(
			ctx,
			`DELETE FROM published_channels
			 WHERE channel_class = ?
			   AND channel_id IN (`+inPlaceholders(len(batch))+`)`,
			args...,
		)
		if err != nil {
			return 0, fmt.Errorf("delete generated channels %v: %w", batch, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("rows affected deleting generated channels %v: %w", batch, err)
		}
		rowsDeleted += int(affected)
	}

	if rowsDeleted > 0 {
		if err := runOrphanChannelChildRowPruneSafetyCheckTx(ctx, tx); err != nil {
			return 0, err
		}
	}
	return rowsDeleted, nil
}

func deleteChannelChildRowsByChannelIDsTx(ctx context.Context, tx *sql.Tx, channelIDs []int64) error {
	channelIDs = normalizeUniquePositiveChannelIDs(channelIDs)
	if len(channelIDs) == 0 {
		return nil
	}

	for start := 0; start < len(channelIDs); start += maxChannelIDsPerSourceBatch {
		end := start + maxChannelIDsPerSourceBatch
		if end > len(channelIDs) {
			end = len(channelIDs)
		}
		batch := channelIDs[start:end]
		args := make([]any, 0, len(batch))
		for _, channelID := range batch {
			args = append(args, channelID)
		}
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM channel_sources
			 WHERE channel_id IN (`+inPlaceholders(len(batch))+`)`,
			args...,
		); err != nil {
			return fmt.Errorf("delete channel sources for generated channels %v: %w", batch, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`DELETE FROM published_channel_dvr_map
			 WHERE channel_id IN (`+inPlaceholders(len(batch))+`)`,
			args...,
		); err != nil {
			return fmt.Errorf("delete dvr mappings for generated channels %v: %w", batch, err)
		}
	}
	return nil
}

func deleteDynamicGeneratedChannelsWhereTx(ctx context.Context, tx *sql.Tx, whereClause string, args ...any) (int, error) {
	channelIDs, err := listDynamicGeneratedChannelIDsByWhereTx(ctx, tx, whereClause, args...)
	if err != nil {
		return 0, err
	}
	return deleteDynamicGeneratedChannelsByChannelIDsTx(ctx, tx, channelIDs)
}

func listDynamicGeneratedChannelIDsByWhereTx(ctx context.Context, tx *sql.Tx, whereClause string, args ...any) ([]int64, error) {
	queryArgs := make([]any, 0, len(args)+1)
	queryArgs = append(queryArgs, channels.ChannelClassDynamicGenerated)
	queryArgs = append(queryArgs, args...)

	rows, err := tx.QueryContext(
		ctx,
		`SELECT channel_id
		 FROM published_channels
		 WHERE channel_class = ?
		   AND (`+whereClause+`)
		 ORDER BY channel_id ASC`,
		queryArgs...,
	)
	if err != nil {
		return nil, fmt.Errorf("query generated channel ids by selector %q: %w", whereClause, err)
	}
	defer rows.Close()

	channelIDs := make([]int64, 0)
	for rows.Next() {
		var channelID int64
		if err := rows.Scan(&channelID); err != nil {
			return nil, fmt.Errorf("scan generated channel id by selector %q: %w", whereClause, err)
		}
		channelIDs = append(channelIDs, channelID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate generated channel ids by selector %q: %w", whereClause, err)
	}
	return channelIDs, nil
}

func normalizeUniquePositiveChannelIDs(channelIDs []int64) []int64 {
	if len(channelIDs) == 0 {
		return nil
	}

	seen := make(map[int64]struct{}, len(channelIDs))
	out := make([]int64, 0, len(channelIDs))
	for _, channelID := range channelIDs {
		if channelID <= 0 {
			continue
		}
		if _, exists := seen[channelID]; exists {
			continue
		}
		seen[channelID] = struct{}{}
		out = append(out, channelID)
	}
	return out
}

func runOrphanChannelChildRowPruneSafetyCheckTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM channel_sources
		 WHERE NOT EXISTS (
			 SELECT 1
			 FROM published_channels pc
			 WHERE pc.channel_id = channel_sources.channel_id
		 )`,
	); err != nil {
		return fmt.Errorf("prune orphan channel_sources rows: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM published_channel_dvr_map
		 WHERE NOT EXISTS (
			 SELECT 1
			 FROM published_channels pc
			 WHERE pc.channel_id = published_channel_dvr_map.channel_id
		 )`,
	); err != nil {
		return fmt.Errorf("prune orphan published_channel_dvr_map rows: %w", err)
	}
	return nil
}
