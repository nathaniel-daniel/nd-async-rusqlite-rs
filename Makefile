OXFMT = pnpx oxfmt

.PHONY: fmt
fmt:
	$(OXFMT) README.md CHANGELOG.md .github **/Cargo.toml
