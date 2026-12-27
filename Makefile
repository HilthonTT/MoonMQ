LUA    ?= lua5.4
DOCKER ?= docker
IMAGE  ?= moonmq:local
CHROME ?= chromium

# Versions live in moonmq-scm-1.rockspec and scripts/install-rocks.sh.
# System-wide installs need sudo; `make deps ROCKS_FLAGS=--local` does not.
deps:
	bash scripts/install-rocks.sh --dev --console $(ROCKS_FLAGS)

test:
	busted

# The smoke test bypasses busted (see its header) and isn't picked up by
# `make test`; run it explicitly. `check` is the full gate CI runs.
smoke:
	$(LUA) spec/storage_smoke.lua

lint:
	luacheck src bin main.lua spec examples

check: lint test smoke

run server:
	$(LUA) main.lua

gateway:
	$(LUA) -e "arg[0]='moonmq-gateway'" bin/gateway.lua

example:
	$(LUA) examples/tcp_client.lua

hash:
	@test -n "$(PASSWORD)" || (echo "usage: make hash PASSWORD=mypass [ITER=10000] [SCRAM=1]" && exit 1)
	@printf '%s\n' "$(PASSWORD)" | $(LUA) bin/moonmq-hash.lua - $(ITER) $(if $(SCRAM),--scram,)

docker:
	$(DOCKER) build -t $(IMAGE) \
		--build-arg GIT_COMMIT=$$(git rev-parse --short HEAD) \
		--build-arg BUILD_TIME=$$(date -u +%Y-%m-%dT%H:%M:%SZ) .

website:
	cd website && npm ci && npm run build

# Renders assets/social-preview.html with any Chromium-based browser.
social-preview:
	$(CHROME) --headless --hide-scrollbars --virtual-time-budget=8000 --window-size=1280,640 \
		--screenshot=$(CURDIR)/assets/social-preview.png file://$(CURDIR)/assets/social-preview.html
	cp assets/social-preview.png website/public/social-preview.png

.PHONY: deps test smoke lint check run server gateway example hash docker website social-preview
