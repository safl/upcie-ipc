.DEFAULT_GOAL := help

.PHONY: help deps html serve clean

help:
	@echo "upcie-ipc docs:"
	@echo "  deps    pipx install ./tooling  (provides upcie-ipc-docs-{serve,build-html})"
	@echo "  html    upcie-ipc-docs-build-html   -> _build/html/"
	@echo "  serve   upcie-ipc-docs-serve        (live rebuild on http://localhost:8000)"
	@echo "  clean   remove _build/"

deps:
	pipx install ./tooling

html:
	upcie-ipc-docs-build-html

serve:
	upcie-ipc-docs-serve

clean:
	rm -rf _build
