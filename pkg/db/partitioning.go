package db

import (
	"fmt"
	"time"
)

func MonthlyPartitionName(baseTable string, at time.Time) string {
	return fmt.Sprintf("%s_%s", baseTable, at.UTC().Format("200601"))
}

func MonthlyPartitionDDL(schema, baseTable, partitionColumn string, at time.Time) string {
	if schema == "" {
		schema = "public"
	}

	start := time.Date(at.UTC().Year(), at.UTC().Month(), 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0)
	name := MonthlyPartitionName(baseTable, at)

	return fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s.%s PARTITION OF %s.%s FOR VALUES FROM ('%s') TO ('%s')`,
		schema,
		name,
		schema,
		baseTable,
		start.Format(time.RFC3339),
		end.Format(time.RFC3339),
	)
}
