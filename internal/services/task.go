package services

import "strings"

func IsTaskTypeEmpty(taskType string) bool {
	return (strings.TrimSpace(taskType) == "")

}
