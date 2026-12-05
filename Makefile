OPAM_SWITCH ?= $(HOME)/Development/bonsai-webui
DUNE = cd $(OPAM_SWITCH) && opam exec -- dune

check:
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings
	cargo test
	RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

golden:
	$(DUNE) exec --root $(CURDIR)/tests/ocaml ./golden.exe > $(CURDIR)/tests/golden.txt

interop:
	cargo build --example interop
	$(DUNE) build --root $(CURDIR)/tests/ocaml ./interop.exe
	tests/interop.sh

.PHONY: check golden interop
