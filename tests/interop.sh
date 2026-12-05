#!/bin/sh
set -eu
rust=target/debug/examples/interop
ocaml=tests/ocaml/_build/default/interop.exe
out=target/interop
port=${INTEROP_PORT:-18741}
mkdir -p $out

pair() {
	: > $out/$1.server
	$2 server $4 > $out/$1.server &
	pid=$!
	until grep -q listening $out/$1.server; do
		kill -0 $pid
		sleep 0.05
	done
	$3 client $5 > $out/$1.client
	wait $pid
	diff -u tests/interop.txt $out/$1.client
	echo "$1 ok"
}

pair ocaml-server-rust-client $ocaml $rust $port 127.0.0.1:$port
port=$((port + 1))
pair rust-server-ocaml-client $rust $ocaml 127.0.0.1:$port $port
