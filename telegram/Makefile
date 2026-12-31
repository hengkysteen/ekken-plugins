TARGETS := darwin/arm64 darwin/amd64 linux/amd64 windows/amd64

.PHONY: check-config
-include .telegram.mk
export TELEGRAM_API_ID TELEGRAM_API_HASH

check-config:
	@case "$$TELEGRAM_API_ID" in ''|0|*[!0-9]*) printf '%s\n' 'Set TELEGRAM_API_ID in .telegram.mk.' >&2; exit 1;; esac
	@case "$$TELEGRAM_API_HASH" in *[!0-9a-fA-F]*) printf '%s\n' 'Set TELEGRAM_API_HASH in .telegram.mk.' >&2; exit 1;; esac
	@if [ "$${#TELEGRAM_API_HASH}" -ne 32 ]; then printf '%s\n' 'Set TELEGRAM_API_HASH in .telegram.mk.' >&2; exit 1; fi

EXTRA_LDFLAGS = -X main.telegramAppID=$$TELEGRAM_API_ID -X main.telegramAppHash=$$TELEGRAM_API_HASH
local release: check-config

include ../plugin.mk
