#!/bin/sh
# Verified checkpoint: writes a NEW timestamped tarball, refuses to publish a suspiciously small one,
# and keeps the previous good ones.
set -e
cd /home/claude
n=$(find lazarus-java -type f \( -name '*.java' -o -name Makefile -o -name '*.proto' \) | wc -l)
if [ "$n" -lt "${MIN_FILES:-1}" ]; then echo "REFUSING to checkpoint: only $n source files (expected >= ${MIN_FILES:-1})"; exit 1; fi
out=/mnt/user-data/outputs/lazarus-java-wip-$(date +%H%M%S).tar.gz
tar -czf "$out" lazarus-java
echo "checkpoint $out: $(tar -tzf "$out" | wc -l) entries, $n source files, $(du -h "$out" | cut -f1)"
ls -t /mnt/user-data/outputs/lazarus-java-wip-*.tar.gz | tail -n +3 | xargs -r rm -f
