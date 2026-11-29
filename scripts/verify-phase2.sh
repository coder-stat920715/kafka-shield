#!/usr/bin/env bash
# Run from the repository root. Requires JDK 21 and Maven 3.9+.
set -euo pipefail
mvn -B -ntp clean verify
mvn -B -ntp dependency:tree -pl common/common-events | tee target-dependency-tree.txt
mvn -B -ntp help:evaluate -Dexpression=kafka.version -q -DforceStdout; echo
