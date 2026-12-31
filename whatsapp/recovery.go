package main

import (
	"os"
	"path/filepath"
	"slices"
)

// Only untouched stores from a previous process are eligible. A live client
// can still be between scanning, confirmation and credential creation.
func (m *manager) recoverSessions(claimed *[]string) error {
	if claimed == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entries, err := os.ReadDir(m.dataDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !sessionPattern.MatchString(id) || slices.Contains(*claimed, id) {
			continue
		}
		if m.clients[id] != nil || m.qrCancels[id] != nil || m.activeUsers[id] > 0 || m.hasSubscription(id) || m.status[id] == "LoggedOut" {
			continue
		}
		if err := os.RemoveAll(filepath.Join(m.dataDir, id)); err != nil {
			return err
		}
	}
	return nil
}
