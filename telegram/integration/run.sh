#!/bin/sh
set -eu
plugin=$(cd "$(dirname "$0")/.." && pwd)
ekken=$(cd "${1:?Pass the Ekken checkout directory}" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$plugin"
cp *.go go.mod go.sum plugin.json "$tmp/"
cp integration/scan.go.txt "$tmp/scan.go"
cd "$tmp"
sed 's/go m.runPairing(/go m.simulateScan(/' manager.go > manager.tmp
grep -q 'go m.simulateScan(' manager.tmp
mv manager.tmp manager.go
go build -mod=readonly -ldflags '-X main.telegramAppID=1 -X main.telegramAppHash=fixture' -o simulated .
cd "$ekken"
printf '{"Replace":{"%s/internal/features/plugins/pnode/telegram_integration_test.go":"%s/integration/host_test.go.txt"}}' "$ekken" "$plugin" > "$tmp/overlay.json"
TG_TEST_BINARIES="$tmp" go test -count=1 -timeout=60s -overlay="$tmp/overlay.json" -run '^TestTelegramPairing$' -v ./internal/features/plugins/pnode
