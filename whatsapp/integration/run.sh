#!/bin/sh
# Run from the WhatsApp plugin with the path to the Ekken checkout.
set -eu
plugin=$(cd "$(dirname "$0")/.." && pwd)
ekken=$(cd "${1:?Pass the Ekken checkout directory}" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$plugin"
# Replace only the outbound QR connection in a disposable test build.
cp *.go go.mod go.sum plugin.json "$tmp/"
cp integration/scan.go.txt "$tmp/scan.go"
cd "$tmp"
sed 's/connectResult <- client.Connect()/connectResult <- simulateScan(client)/' manager.go > manager.tmp
grep -q 'connectResult <- simulateScan(client)' manager.tmp
mv manager.tmp manager.go
go build -mod=readonly -o simulated .
cd "$ekken"
printf '{"Replace":{"%s/internal/features/plugins/pnode/whatsapp_integration_test.go":"%s/integration/host_test.go.txt"}}' "$ekken" "$plugin" > "$tmp/overlay.json"
WA_TEST_BINARIES="$tmp" go test -count=1 -timeout=60s -overlay="$tmp/overlay.json" -run '^TestWhatsAppPairing$' -v ./internal/features/plugins/pnode
