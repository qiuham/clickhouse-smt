#!/bin/bash
# 把本目录同步到 smt 工作区的 /tmp/smt/stateless/scripts
cd "$(dirname "$0")"
tar cf - --exclude=results . | coder ssh --disable-autostart ham/smt -- '[ "$CODER_WORKSPACE_NAME" = smt ] || exit 9; mkdir -p /tmp/smt/stateless/scripts && tar xf - -C /tmp/smt/stateless/scripts'
